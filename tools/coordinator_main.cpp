// coordinator_main.cpp
// Reference distributed coordinator for the Fabric Scheduler multiprocess proof.
// Runs as a real OS process, serves framed loopback TCP, owns a Scheduler, a
// thread-safe in-memory ResourceBroker that grants each resource once, and a
// current-authority ExecutionFabric. A worker whose connection drops is fenced.
#include "fabric_scheduler/scheduler.hpp"
#include "fabric_scheduler/net.hpp"
#include "fabric_scheduler/protocol.hpp"
#include "fabric_scheduler/persistence.hpp"
#include "fabric_scheduler/coding.hpp"
#include "fabric_scheduler/adapters/resource_broker.hpp"
#include "fabric_scheduler/adapters/execution.hpp"
#include "fabric_scheduler/adapters/dependency.hpp"
#include "fabric_scheduler/policy.hpp"
#include "arguments.hpp"
#include "state_file.hpp"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <list>
#include <map>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

using namespace fabric;

namespace {

// Grants a bundle only when none of its resources is held, and all of it or
// nothing. A resource is free again when its commitment is released.
class InMemoryBroker final : public ResourceBroker {
public:
    ResourceCommitResult commit(const std::vector<ResourceClaim>& claims) override {
        std::lock_guard<std::mutex> g(mu_);
        ResourceCommitResult r;
        if (!claims.empty()) r.resourceGeneration = claims.front().resourceGeneration;
        for (const auto& c : claims) {
            if (held_.count(c.resourceId)) {
                r.failureReason = "resource " + std::to_string(c.resourceId.value()) + " is already committed";
                return r;
            }
        }
        r.succeeded = true;
        r.commitmentToken = "tok-" + std::to_string(++nextToken_);
        for (const auto& c : claims) held_[c.resourceId] = r.commitmentToken;
        return r;
    }
    void release(const std::string& token) override {
        std::lock_guard<std::mutex> g(mu_);
        std::erase_if(held_, [&](const auto& entry) { return entry.second == token; });
    }

private:
    std::mutex mu_;
    std::map<ResourceId, std::string> held_;
    std::uint64_t nextToken_{0};
};

// A plan is launchable only when its authority generation equals the authority
// the coordinator is currently issuing (i.e. the plan was not produced under a
// superseded epoch/authority).
class CurrentAuthorityExec final : public ExecutionFabric {
public:
    explicit CurrentAuthorityExec(Scheduler& s) : sched_(s) {}
    ExecutionHandoff authorize(const PlacementPlan& plan) override {
        ExecutionHandoff h;
        h.authorityGeneration = plan.authorityGeneration;
        h.authorized = (plan.authorityGeneration == sched_.current_authority());
        return h;
    }

private:
    Scheduler& sched_;
};

void send_error(TcpChannel& ch, ErrorCode code, const std::string& msg) {
    try {
        ByteWriter w;
        w.put_u16(static_cast<std::uint16_t>(code));
        w.put_string(msg);
        ch.send_frame(MessageType::ERROR, w.take());
    } catch (...) {
        // The peer may have gone away; nothing to do.
    }
}

struct Ctx {
    Ctx(Scheduler& s, InMemoryBroker& b, CurrentAuthorityExec& e, TcpListener& l, std::string file)
        : sched(s), broker(b), exec(e), listener(l), stateFile(std::move(file)) {}
    Scheduler& sched;
    InMemoryBroker& broker;
    CurrentAuthorityExec& exec;
    TcpListener& listener;
    std::string stateFile;
    std::atomic<bool> running{true};
    std::mutex saveMu;
    std::mutex workerMu;
    std::map<WorkerId, WorkerBootId> workers;       // the newest boot of each worker
    std::mutex commitMu;
    std::map<PlacementPlanId, std::string> tokens;  // commitments of committed plans
};

// Epochs, fences, cancellations and supersessions are written when they happen:
// a crash must not bring back an authority that has ended.
bool save_state(Ctx& ctx) {
    std::lock_guard<std::mutex> g(ctx.saveMu);
    try {
        std::ostringstream bytes(std::ios::binary);
        persist_save(ctx.sched.snapshot(), bytes);
        if (fabric_tools::replace_file(ctx.stateFile, bytes.str())) return true;
        std::cerr << "coordinator: cannot write " << ctx.stateFile << std::endl;
    } catch (const std::exception& e) {
        std::cerr << "coordinator: state not saved: " << e.what() << std::endl;
    }
    return false;
}

// Gives back what committed plans hold once they are no longer entitled to it.
void release_lapsed(Ctx& ctx) {
    std::lock_guard<std::mutex> g(ctx.commitMu);
    std::erase_if(ctx.tokens, [&](const auto& entry) {
        const PlacementLifecycleState s = ctx.sched.plan_state(entry.first);
        if (s == PlacementLifecycleState::COMMITTED || s == PlacementLifecycleState::AWAITING_EXECUTION ||
            s == PlacementLifecycleState::ACTIVE)
            return false;
        ctx.broker.release(entry.second);
        return true;
    });
}

// Fence a dropped or replaced worker and advance the coordinator epoch
// monotonically so any plan it touched becomes revalidation-required.
void fence_worker_and_bump(Ctx& ctx, WorkerBootId boot) {
    ctx.sched.fence_worker(boot);
    try {
        ctx.sched.set_epoch(CoordinatorEpoch(ctx.sched.epoch().value() + 1));
    } catch (const FabricError&) {
        // Another connection advanced the epoch further in the meantime.
    }
    release_lapsed(ctx);
    save_state(ctx);
    std::cout << "FENCED " << boot.value() << std::endl;
}

struct Session {
    WorkerId worker;
    WorkerBootId boot;
    bool registered() const { return boot.is_valid(); }
};

// Every boot serves one connection. A newer boot of a worker replaces the older
// one; a boot that was seen before, or belongs to another worker, is refused.
void register_worker(Ctx& ctx, Session& session, WorkerId worker, WorkerBootId boot) {
    if (session.registered()) throw FabricError(ErrorCode::InvalidArgument, "this connection is registered already");
    if (!worker.is_valid() || !boot.is_valid()) throw FabricError(ErrorCode::InvalidArgument, "worker or boot id missing");
    std::optional<WorkerBootId> replaced;
    {
        std::lock_guard<std::mutex> g(ctx.workerMu);
        if (ctx.sched.worker_fenced(boot)) throw FabricError(ErrorCode::StaleAuthority, "worker boot is fenced");
        for (const auto& [id, known] : ctx.workers)
            if (id != worker && known == boot) throw FabricError(ErrorCode::StaleAuthority, "worker boot belongs to another worker");
        const auto it = ctx.workers.find(worker);
        if (it != ctx.workers.end()) {
            if (boot <= it->second) throw FabricError(ErrorCode::StaleAuthority, "worker boot is not newer than the known one");
            if (!ctx.sched.worker_fenced(it->second)) replaced = it->second;
        }
        ctx.workers[worker] = boot;
        session.worker = worker;
        session.boot = boot;
    }
    if (replaced) fence_worker_and_bump(ctx, *replaced);
}

void end_of(const ByteReader& r) {
    if (r.remaining() != 0) throw FabricError(ErrorCode::MalformedFrame, "trailing bytes in payload");
}

void send_plan(TcpChannel& ch, bool produced, const PlacementPlan& plan, const std::string& summary) {
    ByteWriter w;
    w.put_u8(produced ? 1 : 0);
    encode_plan_record(w, plan);
    w.put_string(summary);
    ch.send_frame(MessageType::PLACEMENT_PLAN, w.take());
}

void acknowledge(TcpChannel& ch, MessageType type, std::uint8_t status) {
    ByteWriter w;
    w.put_u8(status);
    ch.send_frame(type, w.take());
}

// Returns false when the connection ends.
bool handle(Ctx& ctx, TcpChannel& ch, Session& session, MessageType type, const std::vector<std::byte>& payload) {
    ByteReader r(payload);
    switch (type) {
        case MessageType::HELLO: {
            ByteWriter w;
            w.put_u64(ctx.sched.epoch().value());
            w.put_u64(static_cast<std::uint64_t>(ctx.sched.candidate_count()));
            ch.send_frame(MessageType::HELLO, w.take());
            return true;
        }
        case MessageType::REGISTER: {
            const WorkerId worker(r.get_u64());
            const WorkerBootId boot(r.get_u64());
            (void)r.get_string();  // display name
            end_of(r);
            register_worker(ctx, session, worker, boot);
            acknowledge(ch, MessageType::REGISTER, 1);
            return true;
        }
        case MessageType::PUBLISH_RESOURCE:
        case MessageType::PUBLISH_TOPOLOGY:
        case MessageType::PUBLISH_CAPACITY:
        case MessageType::PUBLISH_RESERVATION_VIEW:
        case MessageType::PUBLISH_CONGESTION:
        case MessageType::PUBLISH_HEALTH: {
            // Each publish message carries the whole candidate snapshot. A worker
            // vouches for its own evidence only.
            Candidate cand = decode_candidate_record(r);
            end_of(r);
            if (!session.registered() || cand.workerId != session.worker || cand.workerBootId != session.boot)
                throw FabricError(ErrorCode::StaleAuthority, "candidate was not published by its registered worker boot");
            ctx.sched.ingest_candidate(std::move(cand));
            acknowledge(ch, type, 1);
            return true;
        }
        case MessageType::SUBMIT_WORKLOAD: {
            const SchedulingRequest req = decode_request_record(r);
            end_of(r);
            AlwaysReadyDependency dep;
            const PlacementDecision d = ctx.sched.schedule(req, &dep, nullptr);
            send_plan(ch, d.producedPlan, d.plan, d.summary);
            return true;
        }
        case MessageType::QUERY_PLACEMENT: {
            const PlacementPlanId pid(r.get_u64());
            end_of(r);
            const std::optional<PlacementPlan> plan = ctx.sched.plan(pid);
            send_plan(ch, plan.has_value(), plan.value_or(PlacementPlan{}),
                      plan ? to_string(plan->state) : "unknown placement plan");
            return true;
        }
        case MessageType::COMMIT_REQUEST: {
            const PlacementPlanId pid(r.get_u64());
            end_of(r);
            const ResourceCommitResult cr = ctx.sched.commit(pid, ctx.broker);
            if (cr.succeeded) {
                std::lock_guard<std::mutex> g(ctx.commitMu);
                ctx.tokens[pid] = cr.commitmentToken;
            }
            release_lapsed(ctx);  // the plan may have ended before its token was recorded
            ByteWriter w;
            w.put_u8(cr.succeeded ? 1 : 0);
            w.put_u64(cr.resourceGeneration.value());
            w.put_string(cr.commitmentToken);
            w.put_string(cr.failureReason);
            ch.send_frame(MessageType::COMMIT_RESULT, w.take());
            return true;
        }
        case MessageType::EXECUTION_HANDOFF: {
            const PlacementPlanId pid(r.get_u64());
            end_of(r);
            const ExecutionHandoff h = ctx.sched.handoff(pid, ctx.exec);
            release_lapsed(ctx);
            ByteWriter w;
            w.put_u8(h.authorized ? 1 : 0);
            w.put_u64(h.authorityGeneration.value());
            ch.send_frame(MessageType::EXECUTION_RESULT, w.take());
            return true;
        }
        case MessageType::REVALIDATE: {
            const PlacementPlanId pid(r.get_u64());
            GenerationFingerprint fp;
            fp.topology = TopologyGeneration(r.get_u64());
            fp.capacity = CapacityGeneration(r.get_u64());
            fp.reservation = ReservationGeneration(r.get_u64());
            fp.congestion = CongestionGeneration(r.get_u64());
            fp.capability = CapabilityGeneration(r.get_u64());
            fp.health = HealthGeneration(r.get_u64());
            fp.residency = ResidencyGeneration(r.get_u64());
            fp.communicationPlan = CommunicationPlanGeneration(r.get_u64());
            fp.policy = PolicyGeneration(r.get_u64());
            fp.resource = ResourceGeneration(r.get_u64());
            fp.dependency = DependencyGeneration(r.get_u64());
            fp.coordinatorEpoch = CoordinatorEpoch(r.get_u64());
            end_of(r);
            const RevalidationResult rr = ctx.sched.revalidate(pid, fp);
            release_lapsed(ctx);
            ByteWriter w;
            w.put_u8(rr.current ? 1 : 0);
            w.put_u32(static_cast<std::uint32_t>(rr.changes.size()));
            for (const auto& c : rr.changes) w.put_string(c);
            ch.send_frame(MessageType::REVALIDATE, w.take());
            return true;
        }
        case MessageType::CANCEL: {
            const SchedulingRequestId req(r.get_u64());
            end_of(r);
            ctx.sched.cancel(req);
            release_lapsed(ctx);
            if (!save_state(ctx)) throw FabricError(ErrorCode::Internal, "cancelled, but the state could not be saved");
            acknowledge(ch, MessageType::CANCEL, 0);
            return true;
        }
        case MessageType::SUPERSEDE: {
            const SchedulingRequestId oldReq(r.get_u64());
            const SchedulingRequestId newReq(r.get_u64());
            end_of(r);
            ctx.sched.supersede(oldReq, newReq);
            release_lapsed(ctx);
            if (!save_state(ctx)) throw FabricError(ErrorCode::Internal, "superseded, but the state could not be saved");
            acknowledge(ch, MessageType::SUPERSEDE, 0);
            return true;
        }
        case MessageType::SAVE: {
            end_of(r);
            if (!save_state(ctx)) throw FabricError(ErrorCode::Internal, "state file could not be written");
            acknowledge(ch, MessageType::SAVE, 1);
            return true;
        }
        case MessageType::SHUTDOWN: {
            end_of(r);
            // Acknowledged first: once the listener is closed every connection ends.
            try {
                ch.send_frame(MessageType::SHUTDOWN, {});
            } catch (const FabricError&) {
                // The client did not wait for the answer.
            }
            ctx.running.store(false);
            ctx.listener.close();
            return false;
        }
        default:
            throw FabricError(ErrorCode::ProtocolError, "unhandled message type");
    }
}

void serve_connection(Ctx& ctx, TcpChannel& ch) {
    Session session;
    for (bool open = true; open && ctx.running.load();) {
        std::pair<MessageType, std::vector<std::byte>> frame;
        try {
            frame = ch.recv_frame();
        } catch (const std::exception&) {
            break;  // the connection dropped, or its stream is no longer framed
        }
        try {
            open = handle(ctx, ch, session, frame.first, frame.second);
        } catch (const FabricError& e) {
            send_error(ch, e.code(), e.what());
        } catch (const std::exception& e) {
            send_error(ch, ErrorCode::Internal, e.what());
        }
    }
    // Conservative fencing: without its connection a worker vouches for nothing.
    // When the coordinator itself ends, its workers have not died.
    if (session.registered() && ctx.running.load() && !ctx.sched.worker_fenced(session.boot)) fence_worker_and_bump(ctx, session.boot);
}

struct Client {
    explicit Client(TcpChannel channel) : ch(std::move(channel)) {}
    TcpChannel ch;
    std::atomic<bool> done{false};
    std::thread thread;
};

int run(std::uint16_t port, const std::string& stateFile) {
    WinsockInit winsock;

    Scheduler::Config cfg;
    cfg.policy.generation = PolicyGeneration(1);
    cfg.maxCandidatesPerRequest = CoreCount(64);
    Scheduler scheduler(cfg);

    // Recover the durable state a previous incarnation saved, under a fresh
    // coordinator epoch. Without this a restarted coordinator would start again
    // at epoch 1. A state file that cannot be read or validated stops the start:
    // it is never silently replaced by empty state.
    if (std::filesystem::exists(stateFile)) {
        std::ifstream ifs(stateFile, std::ios::binary);
        if (!ifs) throw std::runtime_error("state file cannot be read: " + stateFile);
        Persisted recovered = persist_load(ifs);
        const CoordinatorEpoch next(recovered.epoch.value() + 1);
        // Plans made after the last save are not in the file. Each incarnation
        // numbers its plans from its own range, so none of their ids returns.
        recovered.nextPlanId = std::max(recovered.nextPlanId, (next.value() << 32) + 1);
        scheduler.restore(std::move(recovered));
        scheduler.set_epoch(next);
        std::cout << "RECOVERED epoch " << scheduler.epoch().value() << std::endl;
    }

    InMemoryBroker broker;
    CurrentAuthorityExec exec(scheduler);
    TcpListener listener;
    Ctx ctx(scheduler, broker, exec, listener, stateFile);
    if (!save_state(ctx)) return 1;  // the epoch is durable before anybody acts in it

    const std::uint16_t boundPort = listener.listen(port);
    std::cout << "PORT " << boundPort << std::endl;
    std::cout << "READY" << std::endl;

    std::list<Client> clients;
    bool failed = false;
    while (ctx.running.load()) {
        std::optional<TcpChannel> ch = listener.accept();
        clients.remove_if([](Client& c) {
            if (!c.done.load()) return false;
            c.thread.join();
            return true;
        });
        if (!ch) {
            if (!ctx.running.load()) break;
            std::cerr << "coordinator: accept failed" << std::endl;
            failed = true;
            ctx.running.store(false);
            break;
        }
        Client& client = clients.emplace_back(std::move(*ch));
        client.thread = std::thread([&ctx, &client] {
            serve_connection(ctx, client.ch);
            client.ch.interrupt();  // the peer sees the end now, not when the entry is removed
            client.done.store(true);
        });
    }
    for (Client& client : clients) {
        while (!client.done.load()) {
            client.ch.interrupt();
            std::this_thread::yield();
        }
        client.thread.join();
    }
    return save_state(ctx) && !failed ? 0 : 1;
}

}  // namespace

int main(int argc, char** argv) {
    std::uint16_t port = 0;
    std::string stateFile = "coordinator_state.bin";
    const char* const usage = "usage: coordinator_main [--port <p>] [--state-file <path>]\n"
                              "       port 0 (the default) picks a free port; the port in use is printed\n";
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (a == "--help") {
            std::cout << usage;
            return 0;
        }
        if (a == "--port" && i + 1 < argc && fabric_tools::parse_number(argv[i + 1], port)) {
            ++i;
        } else if (a == "--state-file" && i + 1 < argc && argv[i + 1][0] != '\0') {
            stateFile = argv[++i];
        } else {
            std::cerr << usage;
            return 2;
        }
    }
    try {
        return run(port, stateFile);
    } catch (const std::exception& e) {
        std::cerr << "coordinator: " << e.what() << std::endl;
        return 1;
    }
}
