// multiprocess_proof_test.cpp
// Driver for the real distributed multiprocess proof of Fabric Scheduler.
// Spawns coordinator_main and worker_main as real OS processes (CreateProcess),
// talks to them over real loopback TCP using the framed protocol, and asserts:
//   registration, candidate publication, deterministic scheduling (A wins),
//   commit, execution handoff, worker death -> fencing -> old plan revalidation
//   -> B wins, stale replay rejection, and coordinator restart/recovery (fresh
//   epoch, recovered plans not launchable, cancellation kept, no plan id reuse).
// Usage: multiprocess_proof_test (the paths of the programs are compiled in).
#include "child_process.hpp"
#include "fabric_scheduler/scheduler.hpp"
#include "fabric_scheduler/net.hpp"
#include "fabric_scheduler/protocol.hpp"
#include "fabric_scheduler/persistence.hpp"
#include "fabric_scheduler/coding.hpp"
#include "fabric_scheduler/request.hpp"
#include "fabric_scheduler/candidate.hpp"
#include "fabric_scheduler/placement.hpp"

#include <cstdint>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

using namespace fabric;
using fabric_test::Child;

namespace {

// ---------------------------------------------------------------------------
// Controller helpers over the framed protocol.
// ---------------------------------------------------------------------------
std::pair<MessageType, std::vector<std::byte>> call(TcpChannel& ch,
                                                   MessageType type,
                                                   std::vector<std::byte> payload) {
    ch.send_frame(type, payload);
    return ch.recv_frame();
}

std::vector<std::byte> encode_request(SchedulingRequestId id) {
    SchedulingRequest r;
    r.requestId = id;
    r.generation = SchedulingRequestGeneration(1);
    r.coordinatorEpoch = CoordinatorEpoch(1);
    r.sourceId = SourceId(3);
    r.sourceBootId = SourceBootId(30);
    r.submitOrdinal = id.value();
    r.demand.demandId = WorkloadDemandId(1);
    r.demand.demandGeneration = WorkloadDemandGeneration(1);
    r.demand.workloadId = WorkloadId(4);
    r.demand.workloadGeneration = WorkloadGeneration(1);
    r.demand.accelerator.capability = AcceleratorClass::Cuda;
    r.demand.accelerator.minimumCount = CoreCount(1);
    r.demand.accelerator.targetCount = CoreCount(1);
    r.demand.accelerator.maximumCount = CoreCount(1);
    r.demand.accelerator.vramPerDevice = 4_GiB;
    r.demand.accelerator.capabilityGeneration = CapabilityGeneration(1);
    r.demand.memory.hostMemory = 1_GiB;
    r.demand.memory.pinnedMemory = 256_MiB;
    r.demand.cpuRequired = CoreCount(2);
    r.demand.storage.capacity = 4_GiB;
    // NOTE: requireLocal is left false. The scheduler's HardFilter treats
    // requireLocal as a hard constraint a remote (stateLocal=false) candidate
    // can never satisfy, so a remote survivor would be unschedulable. Leaving
    // it non-required lets the remote worker B be eligible while still ranking
    // strictly below the local worker A (the point of the A-wins -> B-wins
    // ordering).
    r.demand.storage.requireLocal = false;
    r.demand.policyGeneration = PolicyGeneration(1);
    r.demand.requiredTopologyGeneration = TopologyGeneration(1);
    ByteWriter w;
    encode_request_record(w, r);
    return w.take();
}

// Submit a request; returns the plan, or nothing when the coordinator produced
// none (the reason is left in `summary`).
std::optional<PlacementPlan> try_submit(TcpChannel& ch, SchedulingRequestId id, std::string& summary) {
    auto [type, payload] = call(ch, MessageType::SUBMIT_WORKLOAD, encode_request(id));
    if (type != MessageType::PLACEMENT_PLAN)
        throw std::runtime_error("expected PLACEMENT_PLAN, got " +
                                 std::string(to_string(type)));
    ByteReader r(payload);
    const std::uint8_t produced = r.get_u8();
    PlacementPlan plan = decode_plan_record(r);
    summary = r.get_string();
    if (produced == 0) return std::nullopt;
    return plan;
}

PlacementPlan submit_and_get_plan(TcpChannel& ch, SchedulingRequestId id) {
    std::string summary;
    std::optional<PlacementPlan> plan = try_submit(ch, id, summary);
    if (!plan) throw std::runtime_error("no plan produced: " + summary);
    return *plan;
}

struct Hello { std::uint64_t epoch{0}; std::uint64_t candidates{0}; };

Hello hello(TcpChannel& ch) {
    auto [type, payload] = call(ch, MessageType::HELLO, {});
    if (type != MessageType::HELLO) throw std::runtime_error("expected HELLO");
    ByteReader r(payload);
    Hello h;
    h.epoch = r.get_u64();
    h.candidates = r.get_u64();
    return h;
}

void cancel_request(TcpChannel& ch, SchedulingRequestId id) {
    ByteWriter w;
    w.put_u64(id.value());
    auto [type, payload] = call(ch, MessageType::CANCEL, w.take());
    (void)payload;
    if (type != MessageType::CANCEL) throw std::runtime_error("expected CANCEL ack");
}

void save_state(TcpChannel& ch) {
    auto [type, payload] = call(ch, MessageType::SAVE, {});
    (void)payload;
    if (type != MessageType::SAVE) throw std::runtime_error("coordinator did not save its state");
}

ResourceCommitResult commit_plan(TcpChannel& ch, PlacementPlanId pid) {
    ByteWriter w;
    w.put_u64(pid.value());
    auto [type, payload] = call(ch, MessageType::COMMIT_REQUEST, w.take());
    if (type != MessageType::COMMIT_RESULT)
        throw std::runtime_error("expected COMMIT_RESULT");
    ByteReader r(payload);
    ResourceCommitResult cr;
    cr.succeeded = r.get_u8() != 0;
    cr.resourceGeneration = ResourceGeneration(r.get_u64());
    cr.commitmentToken = r.get_string();
    cr.failureReason = r.get_string();
    return cr;
}

ExecutionHandoff handoff_plan(TcpChannel& ch, PlacementPlanId pid) {
    ByteWriter w;
    w.put_u64(pid.value());
    auto [type, payload] = call(ch, MessageType::EXECUTION_HANDOFF, w.take());
    if (type != MessageType::EXECUTION_RESULT)
        throw std::runtime_error("expected EXECUTION_RESULT");
    ByteReader r(payload);
    ExecutionHandoff h;
    h.authorized = r.get_u8() != 0;
    h.authorityGeneration = AuthorityGeneration(r.get_u64());
    return h;
}

bool stale_replay_rejected(TcpChannel& ch) {
    // A candidate supposedly published from worker A's OLD boot (100), which is
    // fenced after A's death. ingest_candidate must throw StaleAuthority.
    Candidate c;
    c.candidateId = CandidateId(777);
    c.candidateGeneration = CandidateGeneration(1);
    c.sourceId = SourceId(777);
    c.sourceBootId = SourceBootId(100100);
    c.workerId = WorkerId(100);
    c.workerBootId = WorkerBootId(100);
    c.provenance = Provenance::Reported;
    c.capacity.vramTotal = 16_GiB;
    ByteWriter w;
    encode_candidate_record(w, c);
    auto [type, payload] = call(ch, MessageType::PUBLISH_RESOURCE, w.take());
    if (type == MessageType::ERROR) {
        ByteReader r(payload);
        const std::uint16_t code = r.get_u16();
        const std::string msg = r.get_string();
        std::cout << "stale replay rejected: code=" << code << " msg=" << msg << "\n";
        return true;
    }
    return false;
}

void require(bool condition, const std::string& what) {
    if (!condition) throw std::runtime_error(what);
}

TcpChannel connect_controller(std::uint16_t port) {
    std::optional<TcpChannel> ch = TcpChannel::connect("127.0.0.1", port);
    require(ch.has_value(), "cannot connect to the coordinator");
    return std::move(*ch);
}

// Starts a worker and waits until its evidence was accepted.
void start_worker(Child& worker, std::uint16_t port, const std::string& name, int boot, const std::string& mode) {
    require(worker.start(FABRIC_WORKER_EXE, "--port " + std::to_string(port) + " --name " + name + " --boot " +
                                                std::to_string(boot) + " --mode " + mode) &&
                worker.wait_line("PUBLISHED " + name),
            "worker " + name + " did not publish: " + worker.output());
    std::cout << "worker " << name << " pid=" << worker.id() << " published\n";
}

void proof() {
    fabric_test::StateFile state("mp_state");
    PlacementPlan plan1, pending;
    Hello before;
    {
        Child coordinator, workerA, workerB;
        const std::uint16_t port = coordinator.start_coordinator(FABRIC_COORDINATOR_EXE, state.path());
        require(port != 0, "coordinator did not start: " + coordinator.output());
        std::cout << "coordinator pid=" << coordinator.id() << " port=" << port << "\n";
        TcpChannel ctrl = connect_controller(port);
        start_worker(workerA, port, "A", 100, "A");
        start_worker(workerB, port, "B", 200, "B");
        require(hello(ctrl).candidates == 2, "candidates were not published");

        // 1) deterministic scheduling: A wins.
        plan1 = submit_and_get_plan(ctrl, SchedulingRequestId(1));
        require(plan1.selectedCandidate == CandidateId(100),
                "expected A (100) to win, got " + std::to_string(plan1.selectedCandidate.value()));
        std::cout << "schedule selected A = 100 (plan " << plan1.planId.value() << ")\n";

        // 2) commit + execution handoff; the device is committed once.
        const ResourceCommitResult cr = commit_plan(ctrl, plan1.planId);
        require(cr.succeeded, "commit failed: " + cr.failureReason);
        const ExecutionHandoff h = handoff_plan(ctrl, plan1.planId);
        require(h.authorized, "handoff not authorized");
        std::cout << "commit ok, handoff authorized (authority " << h.authorityGeneration.value() << ")\n";
        const PlacementPlan second = submit_and_get_plan(ctrl, SchedulingRequestId(3));
        require(second.selectedCandidate == CandidateId(100), "expected A for the second request");
        require(!commit_plan(ctrl, second.planId).succeeded, "one device was committed twice");

        // 3) worker death -> fencing.
        workerA.kill();
        require(coordinator.wait_line("FENCED 100"), "the dead worker was not fenced");
        std::cout << "killed worker A, its boot is fenced\n";

        // 4) resubmit: B wins after A is fenced.
        require(submit_and_get_plan(ctrl, SchedulingRequestId(2)).selectedCandidate == CandidateId(200),
                "B did not win after A died");
        std::cout << "after A death, B won = 200\n";

        // The plan that was active on the dead worker must be revalidated: it
        // can no longer be handed off.
        require(!handoff_plan(ctrl, plan1.planId).authorized, "the dead worker's plan was handed off again");

        // 5) stale replay rejection: neither the evidence nor the boot returns.
        require(stale_replay_rejected(ctrl), "stale replay was not rejected");
        Child replay;
        require(replay.start(FABRIC_WORKER_EXE, "--port " + std::to_string(port) + " --name A --boot 100 --mode A") &&
                    replay.wait() == 1,
                "the fenced boot registered again");

        // 6) coordinator restart/recovery. Request 7 is cancelled and request 8
        //    is left planned but uncommitted; the state is saved and the
        //    coordinator process is killed.
        cancel_request(ctrl, SchedulingRequestId(7));
        pending = submit_and_get_plan(ctrl, SchedulingRequestId(8));
        before = hello(ctrl);
        save_state(ctrl);
        coordinator.kill();
        std::cout << "saved state at epoch " << before.epoch << ", killed coordinator\n";
    }

    Child coordinator, workerC;
    const std::uint16_t port = coordinator.start_coordinator(FABRIC_COORDINATOR_EXE, state.path());
    require(port != 0, "restarted coordinator did not start: " + coordinator.output());
    TcpChannel ctrl = connect_controller(port);
    const Hello after = hello(ctrl);
    require(after.epoch > before.epoch, "recovered coordinator did not advance the epoch (" +
                                            std::to_string(before.epoch) + " -> " + std::to_string(after.epoch) + ")");
    require(after.candidates == 0, "recovered coordinator kept candidate evidence as current");
    // Recovered plans are never blindly usable.
    require(!commit_plan(ctrl, pending.planId).succeeded, "a recovered plan was committed without revalidation");
    require(!handoff_plan(ctrl, plan1.planId).authorized, "a recovered plan was handed off without revalidation");

    // A fresh worker publishes to the recovered coordinator.
    start_worker(workerC, port, "C", 300, "A");

    // The cancelled request stays cancelled across recovery.
    std::string summary;
    require(!try_submit(ctrl, SchedulingRequestId(7), summary), "a cancelled request was planned after recovery");

    // New work is planned under the fresh epoch without reusing a plan id.
    const PlacementPlan fresh = submit_and_get_plan(ctrl, SchedulingRequestId(9));
    require(fresh.selectedCandidate == CandidateId(300),
            "expected C (300) after recovery, got " + std::to_string(fresh.selectedCandidate.value()));
    require(fresh.planId > pending.planId, "plan id " + std::to_string(fresh.planId.value()) + " was reissued after recovery");
    require(commit_plan(ctrl, fresh.planId).succeeded, "commit failed after recovery");
    require(handoff_plan(ctrl, fresh.planId).authorized, "handoff not authorized after recovery");
    std::cout << "recovered at epoch " << after.epoch << ", fresh plan " << fresh.planId.value()
              << " on C = 300 committed and handed off\n";

    // 7) clean shutdown: the coordinator ends by itself, and its worker with it.
    require(call(ctrl, MessageType::SHUTDOWN, {}).first == MessageType::SHUTDOWN, "shutdown was not acknowledged");
    require(coordinator.wait() == 0, "the coordinator did not end cleanly: " + coordinator.output());
    require(workerC.wait() == 0, "the worker did not end with its coordinator");
}

}  // namespace

int main() {
    std::cout << std::unitbuf;
    try {
        WinsockInit winsock;
        proof();
        std::cout << "multiprocess proof PASS\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "multiprocess proof FAIL: " << e.what() << "\n";
        return 1;
    }
}
