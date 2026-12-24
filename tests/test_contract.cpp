// Contract tests: what the scheduler, its persisted state and the reference
// coordinator promise. Usage: test_contract [--only CASE]
#include "test_common.hpp"
#include "child_process.hpp"
#include "fabric_scheduler/persistence.hpp"
#include "fabric_scheduler/coding.hpp"
#include "fabric_scheduler/protocol.hpp"
#include <algorithm>
#include <cstring>
#include <functional>
#include <optional>
#include <sstream>

using fabric_test::Child;
using fabric_test::StateFile;

namespace {

using State = PlacementLifecycleState;

SchedulingRequest request(std::uint64_t id, const DemandSpec& d = {}) { return build_request(d, SchedulingRequestId(id)); }
CandidateSpec local(std::uint64_t id, std::uint64_t generation = 1) {
    CandidateSpec s;
    s.candidateId = CandidateId(id);
    s.candidateGeneration = CandidateGeneration(generation);
    s.workerBootId = WorkerBootId(id + 10);
    s.sourceBootId = SourceBootId(id + 20);
    return s;
}
// A candidate with several devices; `nodes` names the node of each.
Candidate wide(std::uint64_t id, const std::vector<std::uint64_t>& nodes) {
    Candidate c = build_candidate(local(id));
    const DeviceBinding first = c.bindings.front();
    c.bindings.clear();
    for (std::size_t i = 0; i < nodes.size(); ++i) {
        DeviceBinding b = first;
        b.deviceId = DeviceId(id * 100 + i);
        b.resourceId = ResourceId(id * 100 + i);
        b.nodeId = NodeId(nodes[i]);
        b.pcieRoot = "root-" + std::to_string(i);
        c.bindings.push_back(b);
    }
    return c;
}
DemandSpec devices(std::uint32_t minimum, std::uint32_t target) {
    DemandSpec d;
    d.minCount = CoreCount(minimum);
    d.targetCount = CoreCount(target);
    d.maxCount = CoreCount(target);
    d.vramPerDevice = 1_GiB;
    return d;
}
DemandSpec cpu_only() {
    DemandSpec d = devices(0, 0);
    d.capability = AcceleratorClass::None;
    d.capabilityGeneration = CapabilityGeneration(0);
    d.vramPerDevice = ByteCount(0);
    return d;
}
EligibilityStatus judge(const SchedulingRequest& r, const Candidate& c) {
    return HardFilter().evaluate(r, c, nullptr, nullptr).status;
}
std::string saved(const Persisted& p) {
    std::ostringstream out(std::ios::binary);
    persist_save(p, out);
    return out.str();
}
Persisted loaded(const std::string& bytes) {
    std::istringstream in(bytes, std::ios::binary);
    return persist_load(in);
}
// Header and checksum around a payload, as the format defines them.
std::string framed(std::uint32_t version, std::uint8_t flags, const std::string& payload) {
    ByteWriter w;
    w.put_u32(kPersistenceMagic);
    w.put_u32(version);
    w.put_u8(flags);
    w.put_u64(payload.size());
    w.put_bytes(payload.data(), payload.size());
    w.put_u64(fnv1a64_digest(reinterpret_cast<const std::byte*>(payload.data()), payload.size()));
    return std::string(reinterpret_cast<const char*>(w.data().data()), w.size());
}
std::string payload_of(const std::string& file) { return file.substr(17, file.size() - 25); }

class HookPolicy final : public PolicyVeto {
public:
    std::function<void()> hook;
    mutable bool fired{false};
    bool allows(const Candidate&) const override {
        if (!fired) { fired = true; hook(); }
        return true;
    }
    std::string reason(const Candidate&) const override { return {}; }
};

}  // namespace

// ------------------------------------------------------------- what is stored
TESTCASE(topology_requirement_survives_the_wire) {
    DemandSpec d;
    d.requiredTopologyGeneration = TopologyGeneration(7);
    ByteWriter w;
    encode_request_record(w, request(1, d));
    ByteReader r(w.data());
    CHECK(decode_request_record(r).demand.requiredTopologyGeneration == TopologyGeneration(7));
    CHECK(r.remaining() == 0);
}
TESTCASE(topology_requirement_survives_a_restart) {
    Scheduler s(default_config());
    DemandSpec d;
    d.requiredTopologyGeneration = TopologyGeneration(7);
    (void)s.schedule(request(1, d));
    const Persisted p = loaded(saved(s.snapshot()));
    CHECK(p.requests.size() == 1 && p.requests[0].demand.requiredTopologyGeneration == TopologyGeneration(7));
}
TESTCASE(version_1_state_is_read) {
    Scheduler s(default_config());
    s.ingest_candidate(build_candidate(local(1)));
    const auto d = s.schedule(request(1));
    Persisted p = s.snapshot();
    p.requests.clear();  // version 1 records them without the topology generation
    std::string payload = payload_of(saved(p));
    if constexpr (kPersistenceFormatVersion >= 2) payload.resize(payload.size() - 8);  // no fences in version 1
    const Persisted old = loaded(framed(1, 0, payload));
    CHECK(old.plans.size() == 1 && old.plans[0].planId == d.plan.planId);
}
TESTCASE(every_planned_request_is_stored) {
    Scheduler s(default_config());
    s.ingest_candidate(build_candidate(local(1)));
    CHECK(s.schedule(request(1)).producedPlan);
    CHECK(s.snapshot().requests.size() == 1);
}
TESTCASE(a_fence_survives_a_restart) {
    Scheduler s(default_config());
    s.fence_worker(WorkerBootId(11));
    s.fence_source(SourceBootId(22));
    Scheduler again(default_config());
    again.restore(loaded(saved(s.snapshot())));
    expect_fabric_error([&] { again.ingest_candidate(build_candidate(local(1))); }, ErrorCode::StaleAuthority, "fenced worker");
    expect_fabric_error([&] { again.ingest_candidate(build_candidate(local(2))); }, ErrorCode::StaleAuthority, "fenced source");
}
TESTCASE(restoring_takes_no_authority_back) {
    Scheduler old(default_config());
    Scheduler s(default_config());
    s.ingest_candidate(build_candidate(local(1)));
    const auto last = s.schedule(request(1));
    s.set_epoch(CoordinatorEpoch(5));
    const AuthorityGeneration authority = s.current_authority();
    s.fence_worker(WorkerBootId(12));
    s.cancel(SchedulingRequestId(9));
    s.restore(old.snapshot());
    CHECK(s.epoch() == CoordinatorEpoch(5) && s.current_authority() == authority);
    expect_fabric_error([&] { s.ingest_candidate(build_candidate(local(2))); }, ErrorCode::StaleAuthority, "still fenced");
    s.ingest_candidate(build_candidate(local(1)));
    CHECK(!s.schedule(request(9)).producedPlan);
    CHECK(s.schedule(request(2)).plan.planId > last.plan.planId);
}
TESTCASE(older_evidence_does_not_return_after_a_restart) {
    Scheduler s(default_config());
    s.ingest_candidate(build_candidate(local(1, 5)));
    Scheduler again(default_config());
    again.restore(loaded(saved(s.snapshot())));
    expect_fabric_error([&] { again.ingest_candidate(build_candidate(local(1, 4))); }, ErrorCode::StaleGeneration, "older candidate");
    again.ingest_candidate(build_candidate(local(1, 5)));
}
TESTCASE(bytes_after_the_checksum_are_refused) {
    Scheduler s(default_config());
    const std::string file = saved(s.snapshot());
    (void)loaded(file);
    expect_fabric_error([&] { (void)loaded(file + "x"); }, ErrorCode::Corruption, "trailing garbage");
}
TESTCASE(unknown_format_flags_are_refused) {
    Scheduler s(default_config());
    const std::string payload = payload_of(saved(s.snapshot()));
    expect_fabric_error([&] { (void)loaded(framed(kPersistenceFormatVersion, 4, payload)); }, ErrorCode::Corruption, "flags");
}
TESTCASE(a_long_reason_can_be_loaded_again) {
    Scheduler s(default_config());
    s.supersede(SchedulingRequestId(1), SchedulingRequestId(2), std::string(2u << 20, 'r'));
    CHECK(loaded(saved(s.snapshot())).supersessionHistory.size() == 1);
}
TESTCASE(evidence_text_is_bounded) {
    Scheduler s(default_config());
    CandidateSpec c = local(1);
    c.degradationReason = std::string(1u << 20, 'd');
    expect_fabric_error([&] { s.ingest_candidate(build_candidate(c)); }, ErrorCode::InvalidArgument, "long evidence text");
}
TESTCASE(an_unloadable_snapshot_is_not_written) {
    Scheduler s(default_config());
    Persisted p = s.snapshot();
    p.supersessionHistory.push_back(std::string(2u << 20, 'r'));
    std::ostringstream out(std::ios::binary);
    expect_fabric_error([&] { persist_save(p, out); }, ErrorCode::Corruption, "unloadable snapshot");
    CHECK(out.str().empty());
}
TESTCASE(the_history_limit_is_enforced) {
    Scheduler::Config cfg = default_config();
    cfg.policy.maxHistoryEntries = 2;
    Scheduler s(cfg);
    s.ingest_candidate(build_candidate(local(1)));
    PlacementDecision d;
    for (int i = 0; i < 6; ++i) d = s.schedule(request(1));
    const Persisted p = s.snapshot();
    CHECK(p.plans.size() == 3 && p.plans.back().planId == d.plan.planId);  // two superseded ones and the latest
}

// ------------------------------------------------------------ hard constraints
TESTCASE(the_capability_generation_is_required) {
    DemandSpec d;
    d.capabilityGeneration = CapabilityGeneration(2);
    CHECK(judge(request(1, d), build_candidate(local(1))) == EligibilityStatus::REJECT_CAPABILITY);
}
TESTCASE(a_bandwidth_is_required_without_a_nic_flag) {
    DemandSpec d;
    d.networkBandwidth = 800_GiB;
    CHECK(judge(request(1, d), build_candidate(local(1))) == EligibilityStatus::REJECT_NETWORK);
}
TESTCASE(distinct_failure_domains_are_required) {
    SchedulingRequest r = request(1, devices(2, 2));
    r.demand.failureDomains.minimumDistinctDomains = CoreCount(2);
    CHECK(judge(r, wide(1, {1, 1})) == EligibilityStatus::REJECT_FAILURE_DOMAIN);
    CHECK(judge(r, wide(1, {1, 1, 2})) == EligibilityStatus::ELIGIBLE);
}
TESTCASE(colocation_is_avoided) {
    SchedulingRequest r = request(1, devices(2, 2));
    r.demand.failureDomains.avoidColocation = true;
    CHECK(judge(r, wide(1, {1, 1})) == EligibilityStatus::REJECT_FAILURE_DOMAIN);
    CHECK(judge(r, wide(1, {1, 2})) == EligibilityStatus::ELIGIBLE);
}
TESTCASE(devices_of_one_root_share_it) {
    SchedulingRequest r = request(1, devices(2, 2));
    r.demand.failureDomains.avoidSingleRoot = true;
    Candidate c = wide(1, {1, 2});
    CHECK(judge(r, c) == EligibilityStatus::ELIGIBLE);
    c.bindings[1].pcieRoot = c.bindings[0].pcieRoot;
    CHECK(judge(r, c) == EligibilityStatus::REJECT_FAILURE_DOMAIN);
}
TESTCASE(unknown_capacity_is_insufficient_for_any_workload) {
    CandidateSpec c = local(1);
    c.capacityProvenance = Provenance::Unknown;
    CHECK(judge(request(1, cpu_only()), build_candidate(c)) == EligibilityStatus::INSUFFICIENT_EVIDENCE);
}
TESTCASE(the_policy_can_require_fault_diversity) {
    Scheduler::Config cfg = default_config();
    cfg.policy.requireFaultDiversity = true;
    Scheduler s(cfg);
    CandidateSpec c = local(1);
    c.sharesPcieRoot = true;
    s.ingest_candidate(build_candidate(c));
    CHECK(!s.schedule(request(1)).producedPlan);
}

// --------------------------------------------------------------- plan contents
TESTCASE(a_plan_takes_the_devices_it_wants) {
    Scheduler s(default_config());
    s.ingest_candidate(wide(1, {1, 1, 2, 2}));
    const auto d = s.schedule(request(1, devices(1, 2)));
    CHECK(d.producedPlan && d.plan.claims.size() == 2 && d.plan.bindings.size() == 2);
    CHECK(d.plan.bindings[0].nodeId != d.plan.bindings[1].nodeId);
}
TESTCASE(a_plan_takes_devices_of_the_required_class) {
    Scheduler s(default_config());
    Candidate c = wide(1, {1, 1});
    c.bindings[0].capability = AcceleratorClass::Rocm;
    s.ingest_candidate(c);
    const auto d = s.schedule(request(1));
    CHECK(d.producedPlan && d.plan.claims.size() == 1 && d.plan.claims[0].resourceId == c.bindings[1].resourceId);
}
TESTCASE(a_cpu_workload_claims_no_accelerator) {
    Scheduler s(default_config());
    s.ingest_candidate(build_candidate(local(1)));
    const auto d = s.schedule(request(1, cpu_only()));
    CHECK(d.producedPlan && d.plan.claims.empty());
}
TESTCASE(the_fallback_list_is_bounded) {
    Scheduler::Config cfg = default_config();
    cfg.maxCandidatesPerRequest = CoreCount(3);
    Scheduler s(cfg);
    for (std::uint64_t i = 1; i <= 6; ++i) s.ingest_candidate(build_candidate(local(i)));
    CHECK(s.schedule(request(1)).plan.fallbackCandidates.size() == 2);
}

// --------------------------------------------------------------------- ranking
TESTCASE(what_is_not_needed_costs_nothing) {
    Scheduler s(default_config());
    CandidateSpec without = local(1);
    without.vramAvailable = ByteCount(0);
    s.ingest_candidate(build_candidate(without));
    s.ingest_candidate(build_candidate(local(2)));
    CHECK(s.schedule(request(1, cpu_only())).plan.selectedCandidate == CandidateId(1));
}
TESTCASE(stronger_evidence_breaks_a_tie) {
    Scheduler s(default_config());
    CandidateSpec estimated = local(1);
    estimated.capacityProvenance = Provenance::Estimated;
    s.ingest_candidate(build_candidate(estimated));
    s.ingest_candidate(build_candidate(local(2)));
    CHECK(s.schedule(request(1)).plan.selectedCandidate == CandidateId(2));
}
TESTCASE(energy_ranks_only_when_allowed) {
    for (const bool allowed : {false, true}) {
        Scheduler::Config cfg = default_config();
        cfg.policy.allowEnergyRanking = allowed;
        Scheduler s(cfg);
        s.ingest_candidate(build_candidate(local(1)));
        const auto d = s.schedule(request(1));
        for (const RankFactor& f : d.plan.selectedFactors)
            if (f.kind == RankFactorKind::EnergyPower) CHECK((f.weight != 0.0) == allowed);
    }
}
TESTCASE(a_weight_must_be_a_finite_cost) {
    Scheduler::Config cfg = default_config();
    cfg.rankOptions.weights.weight[3] = std::numeric_limits<double>::quiet_NaN();
    expect_fabric_error([&] { Scheduler s(cfg); }, ErrorCode::NonFinite, "NaN weight");
}

// ------------------------------------------------------------------- authority
TESTCASE(a_republished_candidate_outdates_its_plan) {
    Scheduler s(default_config());
    s.ingest_candidate(build_candidate(local(1)));
    const auto d = s.schedule(request(1));
    Candidate other = build_candidate(local(1, 2));  // the same evidence generations, another device
    other.bindings[0].resourceId = ResourceId(77);
    s.ingest_candidate(other);
    TestBroker broker;
    CHECK(!s.commit(d.plan.planId, broker).succeeded && broker.commits.load() == 0);
    CHECK(s.plan_state(d.plan.planId) == State::REVALIDATION_REQUIRED);
}
TESTCASE(revalidation_sees_the_evidence_of_the_scheduler) {
    Scheduler s(default_config());
    s.ingest_candidate(build_candidate(local(1)));
    const auto d = s.schedule(request(1));
    CHECK(s.revalidate(d.plan.planId, d.plan.generations).current);
    s.ingest_candidate(build_candidate(local(1, 2)));
    CHECK(!s.revalidate(d.plan.planId, d.plan.generations).current);
}
TESTCASE(a_newer_request_replaces_the_older_plan_without_a_place) {
    Scheduler s(default_config());
    s.ingest_candidate(build_candidate(local(1)));
    const auto d = s.schedule(request(1));
    DemandSpec large;
    large.vramPerDevice = 64_GiB;
    SchedulingRequest newer = request(1, large);
    newer.generation = SchedulingRequestGeneration(2);
    CHECK(!s.schedule(newer).producedPlan);
    CHECK(s.plan_state(d.plan.planId) == State::SUPERSEDED);
    expect_fabric_error([&] { (void)s.schedule(request(1)); }, ErrorCode::StaleGeneration, "older request");
}
TESTCASE(one_request_is_committed_once) {
    Scheduler s(default_config());
    s.ingest_candidate(build_candidate(local(1)));
    TestBroker broker;
    const auto first = s.schedule(request(1));
    CHECK(s.commit(first.plan.planId, broker).succeeded);
    const auto second = s.schedule(request(1));
    CHECK(second.producedPlan && !s.commit(second.plan.planId, broker).succeeded);
    CHECK(broker.commits.load() == 1);
}
TESTCASE(a_request_needs_an_identity) {
    Scheduler s(default_config());
    expect_fabric_error([&] { (void)s.schedule(request(0)); }, ErrorCode::InvalidArgument, "request id missing");
    SchedulingRequest r = request(1);
    r.generation = SchedulingRequestGeneration(0);
    expect_fabric_error([&] { (void)s.schedule(r); }, ErrorCode::InvalidArgument, "request generation missing");
}
TESTCASE(a_request_superseded_during_evaluation_gets_no_plan) {
    Scheduler s(default_config());
    s.ingest_candidate(build_candidate(local(1)));
    HookPolicy pol;
    pol.hook = [&] { s.supersede(SchedulingRequestId(1), SchedulingRequestId(2)); };
    CHECK(!s.schedule(request(1), nullptr, &pol).producedPlan);
}
TESTCASE(a_request_cannot_supersede_itself) {
    Scheduler s(default_config());
    s.ingest_candidate(build_candidate(local(1)));
    const auto d = s.schedule(request(1));
    expect_fabric_error([&] { s.supersede(SchedulingRequestId(1), SchedulingRequestId(1)); }, ErrorCode::InvalidArgument, "itself");
    CHECK(s.plan_state(d.plan.planId) == State::PLAN_READY);
}
TESTCASE(a_live_worker_keeps_its_candidate) {
    Scheduler s(default_config());
    s.ingest_candidate(build_candidate(local(1)));
    CandidateSpec foreign = local(1, 2);
    foreign.workerId = WorkerId(2000);
    foreign.workerBootId = WorkerBootId(99);
    expect_fabric_error([&] { s.ingest_candidate(build_candidate(foreign)); }, ErrorCode::StaleAuthority, "foreign candidate");
    s.fence_worker(WorkerBootId(11));
    s.ingest_candidate(build_candidate(foreign));
}
TESTCASE(a_failed_commit_names_no_generation) {
    Scheduler s(default_config());
    TestBroker broker;
    CHECK(!s.commit(PlacementPlanId(9), broker).resourceGeneration.is_valid());
}

// ----------------------------------------------------------------- coordinator
TESTCASE(a_served_port_belongs_to_one_listener) {
    TcpListener first, second;
    const std::uint16_t port = first.listen(0);
    expect_fabric_error([&] { (void)second.listen(port); }, ErrorCode::ProtocolError, "port in use");
}

namespace {

using Answer = std::pair<MessageType, std::vector<std::byte>>;

// A client connection; a lost connection answers with SHUTDOWN and no bytes.
class Client {
public:
    explicit Client(std::uint16_t port) : ch_(TcpChannel::connect("127.0.0.1", port)) { CHECK(ch_.has_value()); }
    Answer ask(MessageType type, std::vector<std::byte> payload) {
        try {
            ch_->send_frame(type, payload);
            return ch_->recv_frame();
        } catch (const FabricError&) {
            return {MessageType::SHUTDOWN, {}};
        }
    }
    Answer ask(MessageType type, std::initializer_list<std::uint64_t> numbers) {
        ByteWriter w;
        for (const std::uint64_t n : numbers) w.put_u64(n);
        return ask(type, w.take());
    }
    bool enroll(std::uint64_t worker, std::uint64_t boot) {
        ByteWriter w;
        w.put_u64(worker);
        w.put_u64(boot);
        w.put_string("test");
        return ask(MessageType::REGISTER, w.take()).first == MessageType::REGISTER;
    }
    // Publishes candidate `id` of the worker.
    bool publish(std::uint64_t worker, std::uint64_t boot, std::uint64_t id, MessageType type = MessageType::PUBLISH_RESOURCE) {
        CandidateSpec s = local(id);
        s.workerId = WorkerId(worker);
        s.workerBootId = WorkerBootId(boot);
        ByteWriter w;
        encode_candidate_record(w, build_candidate(s));
        return ask(type, w.take()).first == type;
    }
    // The id of the plan for the request; 0 when there is none.
    std::uint64_t plan(const SchedulingRequest& r) {
        ByteWriter w;
        encode_request_record(w, r);
        const Answer a = ask(MessageType::SUBMIT_WORKLOAD, w.take());
        if (a.first != MessageType::PLACEMENT_PLAN) return 0;
        ByteReader b(a.second);
        return b.get_u8() == 1 ? decode_plan_record(b).planId.value() : 0;
    }
    bool commit(std::uint64_t plan) {
        const Answer a = ask(MessageType::COMMIT_REQUEST, {plan});
        return a.first == MessageType::COMMIT_RESULT && a.second.front() == std::byte{1};
    }
    void drop() { ch_.reset(); }

private:
    std::optional<TcpChannel> ch_;
};

const std::string kCoordinator = FABRIC_COORDINATOR_EXE;
const std::string kWorker = FABRIC_WORKER_EXE;

}  // namespace

TESTCASE(shutdown_ends_the_coordinator) {
    StateFile state("contract_shutdown");
    Child server;
    const std::uint16_t port = server.start_coordinator(kCoordinator, state.path());
    Client idle(port), controller(port);
    CHECK(idle.enroll(1, 5));
    CHECK(controller.ask(MessageType::SHUTDOWN, {}).first == MessageType::SHUTDOWN);
    CHECK(server.wait() == 0);
}
TESTCASE(a_replayed_boot_neither_registers_nor_fences) {
    StateFile state("contract_replay");
    Child server;
    const std::uint16_t port = server.start_coordinator(kCoordinator, state.path());
    Client live(port);
    CHECK(live.enroll(1, 5));
    {
        Client replay(port);
        CHECK(!replay.enroll(1, 5));
        CHECK(!replay.enroll(2, 5));
    }
    CHECK(live.publish(1, 5, 1));
}
TESTCASE(evidence_comes_from_its_registered_worker) {
    StateFile state("contract_publish");
    Child server;
    const std::uint16_t port = server.start_coordinator(kCoordinator, state.path());
    Client unregistered(port), worker(port);
    CHECK(!unregistered.publish(1, 5, 1));
    CHECK(worker.enroll(1, 5));
    CHECK(!worker.publish(2, 6, 1));
    CHECK(worker.publish(1, 5, 1));
}
TESTCASE(a_newer_boot_replaces_the_older_one) {
    StateFile state("contract_newer");
    Child server;
    const std::uint16_t port = server.start_coordinator(kCoordinator, state.path());
    Client older(port), newer(port);
    CHECK(older.enroll(1, 5) && older.publish(1, 5, 1));
    CHECK(newer.enroll(1, 6));
    CHECK(server.wait_line("FENCED 5"));
    CHECK(!older.publish(1, 5, 2));
    CHECK(newer.publish(1, 6, 3));
}
TESTCASE(a_device_is_committed_once) {
    StateFile state("contract_commit");
    Child server;
    const std::uint16_t port = server.start_coordinator(kCoordinator, state.path());
    Client c(port);
    CHECK(c.enroll(1, 5) && c.publish(1, 5, 1));
    CHECK(c.commit(c.plan(request(1))));
    CHECK(!c.commit(c.plan(request(2))));
    CHECK(c.ask(MessageType::CANCEL, {1}).first == MessageType::CANCEL);  // gives the device back
    CHECK(c.commit(c.plan(request(3))));
}
TESTCASE(every_documented_message_is_served) {
    StateFile state("contract_messages");
    Child server;
    const std::uint16_t port = server.start_coordinator(kCoordinator, state.path());
    Client c(port);
    CHECK(c.enroll(1, 5));
    CHECK(c.publish(1, 5, 1, MessageType::PUBLISH_TOPOLOGY));
    CHECK(c.publish(1, 5, 2, MessageType::PUBLISH_RESERVATION_VIEW));
    const std::uint64_t plan = c.plan(request(1));
    const Answer a = c.ask(MessageType::QUERY_PLACEMENT, {plan});
    CHECK(a.first == MessageType::PLACEMENT_PLAN);
    ByteReader r(a.second);
    CHECK(r.get_u8() == 1 && decode_plan_record(r).planId.value() == plan);
}
TESTCASE(trailing_bytes_are_refused) {
    StateFile state("contract_trailing");
    Child server;
    const std::uint16_t port = server.start_coordinator(kCoordinator, state.path());
    Client c(port);
    CHECK(c.ask(MessageType::CANCEL, {1, 2}).first == MessageType::ERROR);
    CHECK(c.ask(MessageType::CANCEL, {1}).first == MessageType::CANCEL);
}
TESTCASE(the_wire_keeps_the_topology_requirement) {
    StateFile state("contract_topology");
    Child server;
    const std::uint16_t port = server.start_coordinator(kCoordinator, state.path());
    Client c(port);
    CHECK(c.enroll(1, 5) && c.publish(1, 5, 1));  // topology generation 1
    DemandSpec d;
    d.requiredTopologyGeneration = TopologyGeneration(2);
    CHECK(c.plan(request(1, d)) == 0);
    CHECK(c.plan(request(2)) != 0);
}
TESTCASE(fences_and_cancellations_survive_a_crash) {
    StateFile state("contract_crash");
    {
        Child server;
        const std::uint16_t port = server.start_coordinator(kCoordinator, state.path());
        Client worker(port), controller(port);
        CHECK(worker.enroll(1, 5));
        CHECK(controller.ask(MessageType::CANCEL, {7}).first == MessageType::CANCEL);
        worker.drop();
        // This line follows the write of the state file.
        CHECK(server.wait_line("FENCED 5"));
        server.kill();
    }
    Child server;
    const std::uint16_t port = server.start_coordinator(kCoordinator, state.path());
    Client c(port);
    CHECK(!c.enroll(1, 5));
    CHECK(c.enroll(1, 6) && c.publish(1, 6, 1));
    CHECK(c.plan(request(7)) == 0);
    CHECK(c.plan(request(8)) != 0);
}
TESTCASE(a_plan_id_is_not_issued_again_after_a_crash) {
    StateFile state("contract_ids");
    std::uint64_t before = 0;
    {
        Child server;
        const std::uint16_t port = server.start_coordinator(kCoordinator, state.path());
        Client c(port);
        CHECK(c.enroll(1, 5) && c.publish(1, 5, 1));
        before = c.plan(request(1));
        CHECK(before != 0);
        server.kill();  // nothing asked for a save
    }
    Child server;
    const std::uint16_t port = server.start_coordinator(kCoordinator, state.path());
    Client c(port);
    CHECK(c.enroll(1, 6) && c.publish(1, 6, 1));
    CHECK(c.plan(request(2)) > before);
}
TESTCASE(wrong_arguments_are_refused) {
    for (const char* args : {"--port 70000", "--port 1x", "--port 0 --sate-file x"}) {
        Child server;
        CHECK(server.start(kCoordinator, args) && !server.wait_line("READY") && server.wait() == 2);
    }
    Child worker;
    CHECK(worker.start(kWorker, "--port 1 --boot 1 --mode Z") && worker.wait() == 2);
}
TESTCASE(a_refused_worker_ends) {
    StateFile state("contract_refused");
    Child server;
    const std::uint16_t port = server.start_coordinator(kCoordinator, state.path());
    Client live(port);
    CHECK(live.enroll(9, 5));
    Child worker;
    CHECK(worker.start(kWorker, "--port " + std::to_string(port) + " --name W --boot 5 --mode A"));
    CHECK(worker.wait() == 1);
    CHECK(!worker.wait_line("PUBLISHED"));
}

int main(int argc, char** argv) {
    std::setvbuf(stdout, nullptr, _IONBF, 0);
    WinsockInit winsock;
    auto& cases = testharness::registry();
    if (argc == 3 && std::strcmp(argv[1], "--only") == 0) {
        const std::string only = argv[2];
        std::erase_if(cases, [&](const testharness::TestCase& c) { return only != c.name; });
        if (cases.empty()) return 2;
    } else if (argc != 1) {
        return 2;
    }
    return testharness::run_all("test_contract") == 0 ? 0 : 1;
}
