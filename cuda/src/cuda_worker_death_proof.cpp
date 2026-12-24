// Integrated CUDA worker-death proof. Real OS processes: the coordinator, two CUDA
// workers and a third that replaces the first. The placement gates every real
// CUDA launch; the driver waits for what the processes say, never for a time.
#include "child_process.hpp"
#include "fabric_scheduler/scheduler.hpp"
#include "fabric_scheduler/net.hpp"
#include "fabric_scheduler/protocol.hpp"
#include "fabric_scheduler/persistence.hpp"
#include "fabric_scheduler/coding.hpp"

#include <cstdint>
#include <cstdio>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

using namespace fabric;
using fabric_test::Child;

namespace {

void require(bool condition, const std::string& what) {
    if (!condition) throw std::runtime_error(what);
}

SchedulingRequest make_request(SchedulingRequestId r, WorkloadDemandId d) {
    SchedulingRequest q;
    q.requestId = r; q.generation = SchedulingRequestGeneration(1);
    q.coordinatorEpoch = CoordinatorEpoch(1);
    q.sourceId = SourceId(3); q.sourceBootId = SourceBootId(30);
    q.demand.demandId = d; q.demand.demandGeneration = WorkloadDemandGeneration(1);
    q.demand.workloadId = WorkloadId(4); q.demand.workloadGeneration = WorkloadGeneration(1);
    q.demand.accelerator.capability = AcceleratorClass::Cuda;
    q.demand.accelerator.minimumCount = CoreCount(1); q.demand.accelerator.targetCount = CoreCount(1);
    q.demand.accelerator.maximumCount = CoreCount(1); q.demand.accelerator.vramPerDevice = 512_MiB;
    q.demand.accelerator.capabilityGeneration = CapabilityGeneration(1);
    q.demand.memory.hostMemory = 1_GiB; q.demand.memory.pinnedMemory = 64_MiB;
    q.demand.cpuRequired = CoreCount(2); q.demand.storage.capacity = 1_GiB;
    q.demand.policyGeneration = PolicyGeneration(1); q.demand.requiredTopologyGeneration = TopologyGeneration(1);
    return q;
}

std::pair<MessageType, std::vector<std::byte>> call(TcpChannel& ch, MessageType t, std::vector<std::byte> payload) {
    ch.send_frame(t, payload);
    return ch.recv_frame();
}

// A CUDA worker and the control channel on which it takes EXECUTE directives.
struct CudaWorker {
    Child process;
    std::optional<TcpChannel> control;
};

void start_worker(CudaWorker& w, TcpListener& ctrl, std::uint16_t coordPort, std::uint16_t ctrlPort,
                  std::uint64_t boot, const std::string& name, const std::string& mode) {
    require(w.process.start(FABRIC_CUDA_WORKER_EXE,
                            "--coord-port " + std::to_string(coordPort) + " --ctrl-port " + std::to_string(ctrlPort) +
                                " --boot " + std::to_string(boot) + " --name " + name + " --mode " + mode) &&
                w.process.wait_line("CONTROL " + name),
            name + " did not start: " + w.process.output());
    // The worker has connected and sent its registration, so neither call waits for it.
    w.control = ctrl.accept();
    require(w.control.has_value(), name + ": no control channel");
    const auto fr = w.control->recv_frame();
    ByteReader r(fr.second);
    require(fr.first == MessageType::REGISTER && r.get_u64() == boot, name + ": wrong control registration");
}

PlacementPlan submit(TcpChannel& c, std::uint64_t request) {
    ByteWriter w;
    encode_request_record(w, make_request(SchedulingRequestId(request), WorkloadDemandId(request)));
    const auto r = call(c, MessageType::SUBMIT_WORKLOAD, w.take());
    require(r.first == MessageType::PLACEMENT_PLAN, "no placement answer");
    ByteReader br(r.second);
    require(br.get_u8() == 1, "no plan was produced");
    return decode_plan_record(br);
}

bool commit(TcpChannel& c, PlacementPlanId pid) {
    ByteWriter w;
    w.put_u64(pid.value());
    const auto r = call(c, MessageType::COMMIT_REQUEST, w.take());
    require(r.first == MessageType::COMMIT_RESULT, "no commit answer");
    return ByteReader(r.second).get_u8() == 1;
}

bool handoff(TcpChannel& c, PlacementPlanId pid, std::uint64_t& authority) {
    ByteWriter w;
    w.put_u64(pid.value());
    const auto r = call(c, MessageType::EXECUTION_HANDOFF, w.take());
    require(r.first == MessageType::EXECUTION_RESULT, "no handoff answer");
    ByteReader br(r.second);
    const bool authorized = br.get_u8() == 1;
    authority = br.get_u64();
    return authorized;
}

// Real CUDA work on the worker that the plan selected.
void execute(CudaWorker& w, const PlacementPlan& plan, std::uint64_t authority, const char* what) {
    ByteWriter ew;
    ew.put_u64(plan.planId.value()); ew.put_u64(authority); ew.put_u64(256ull << 20);
    const auto er = call(*w.control, MessageType::EXECUTE, ew.take());
    require(er.first == MessageType::EXECUTION_RESULT, std::string(what) + ": no execution result");
    ByteReader eb(er.second);
    require(eb.get_u64() == plan.planId.value() && eb.get_u64() == authority, std::string(what) + ": result of another plan");
    const double parity = eb.get_double();
    const std::uint64_t before = eb.get_u64(), after = eb.get_u64();
    require(eb.get_u8() == 1 && parity == 1.0, std::string(what) + ": CUDA work failed");
    require(after + (4ull << 20) >= before, std::string(what) + ": device memory was not returned");
    std::printf("%s real CUDA parity=1.0 baseline %llu->%llu\n", what, (unsigned long long)before, (unsigned long long)after);
}

void proof() {
    fabric_test::StateFile state("cuda_death");
    TcpListener ctrl;
    const std::uint16_t ctrlPort = ctrl.listen(0);
    Child coordinator;
    CudaWorker workerA, workerB, workerA2;
    const std::uint16_t port = coordinator.start_coordinator(FABRIC_COORDINATOR_EXE, state.path());
    require(port != 0, "coordinator did not start: " + coordinator.output());
    std::optional<TcpChannel> controller = TcpChannel::connect("127.0.0.1", port);
    require(controller.has_value(), "cannot connect to the coordinator");
    start_worker(workerA, ctrl, port, ctrlPort, 100, "cudaA", "A");
    start_worker(workerB, ctrl, port, ctrlPort, 200, "cudaB", "B");

    std::uint64_t authority = 0;
    const PlacementPlan p1 = submit(*controller, 1);
    require(p1.selectedCandidate == CandidateId(100), "A was not selected");
    require(commit(*controller, p1.planId), "commit on A failed");
    require(handoff(*controller, p1.planId, authority), "handoff to A was not authorized");
    std::printf("phase1 A selected, commit ok, handoff authorized\n");
    execute(workerA, p1, authority, "phase1 A");

    workerA.process.kill();
    require(coordinator.wait_line("FENCED 100"), "the dead worker was not fenced");
    require(submit(*controller, 2).selectedCandidate == CandidateId(200), "B did not win after A died");
    std::printf("phase2 killed worker A; B won = 200\n");

    Candidate stale; stale.candidateId = CandidateId(100); stale.candidateGeneration = CandidateGeneration(2);
    stale.workerId = WorkerId(100); stale.workerBootId = WorkerBootId(100);
    stale.sourceId = SourceId(77000); stale.sourceBootId = SourceBootId(79000);
    stale.provenance = Provenance::Measured;
    DeviceBinding b; b.deviceId = DeviceId(1); b.deviceGeneration = DeviceGeneration(1);
    b.resourceId = ResourceId(1); b.resourceGeneration = ResourceGeneration(1);
    b.nodeId = NodeId(1); b.nodeGeneration = NodeGeneration(1);
    b.memoryDomainId = MemoryDomainId(1); b.memoryDomainGeneration = MemoryDomainGeneration(1);
    b.nicId = NicId(1); b.nicGeneration = NicGeneration(1); b.storageId = StorageEndpointId(1); b.storageGeneration = StorageEndpointGeneration(1);
    b.cpuDomainId = CpuDomainId(1); b.cpuDomainGeneration = CpuDomainGeneration(1);
    b.capability = AcceleratorClass::Cuda; b.cudaCompatibility = 120; b.capabilityCurrent = true; b.capabilityGeneration = CapabilityGeneration(1);
    stale.bindings.push_back(b);
    stale.capacity.generation = CapacityGeneration(1); stale.capacity.vramAvailable = 6_GiB; stale.capacity.contiguousMemory = true;
    stale.capacity.provenance = Provenance::Measured;
    stale.health.generation = HealthGeneration(1); stale.health.ready = true; stale.health.provenance = Provenance::Measured;
    stale.congestion.generation = CongestionGeneration(1); stale.congestion.provenance = Provenance::Measured;
    stale.locality.topologyGeneration = TopologyGeneration(1); stale.locality.provenance = Provenance::Reported;
    stale.communication.planGeneration = CommunicationPlanGeneration(1); stale.communication.provenance = Provenance::Derived;
    stale.residency.residencyGeneration = ResidencyGeneration(1); stale.residency.provenance = Provenance::Reported;
    stale.policyGeneration = PolicyGeneration(1);
    ByteWriter w;
    encode_candidate_record(w, stale);
    const auto refused = call(*controller, MessageType::PUBLISH_RESOURCE, w.take());
    require(refused.first == MessageType::ERROR &&
                ByteReader(refused.second).get_u16() == static_cast<std::uint16_t>(ErrorCode::StaleAuthority),
            "the replay of the dead boot was not refused");
    std::printf("phase3 stale worker-boot replay rejected\n");

    require(!handoff(*controller, p1.planId, authority), "the stale plan was handed off");
    std::printf("phase4 stale handoff rejected before any CUDA launch\n");

    start_worker(workerA2, ctrl, port, ctrlPort, 300, "cudaA2", "A");
    const PlacementPlan p3 = submit(*controller, 3);
    require(p3.selectedCandidate == CandidateId(300), "A2 was not selected");
    require(commit(*controller, p3.planId), "commit on A2 failed");
    require(handoff(*controller, p3.planId, authority), "handoff to A2 was not authorized");
    std::printf("phase5 fresh scheduling selected A2 = 300 (fresh authority %llu)\n", (unsigned long long)authority);
    execute(workerA2, p3, authority, "phase5 A2");

    for (CudaWorker* worker : {&workerB, &workerA2}) {
        worker->control->send_frame(MessageType::SHUTDOWN, {});
        require(worker->process.wait() == 0, "a CUDA worker did not end cleanly");
    }
    require(call(*controller, MessageType::SHUTDOWN, {}).first == MessageType::SHUTDOWN, "shutdown was not acknowledged");
    require(coordinator.wait() == 0, "the coordinator did not end cleanly");
}

}  // namespace

int main() {
    setvbuf(stdout, nullptr, _IONBF, 0);
    std::printf("CUDA worker-death integrated proof\n");
    try {
        WinsockInit winsock;
        proof();
    } catch (const std::exception& e) {
        std::printf("FAILED: %s\n", e.what());
        return 1;
    }
    std::printf("INTEGRATED CUDA WORKER-DEATH SCHEDULING: PASS\n");
    return 0;
}
