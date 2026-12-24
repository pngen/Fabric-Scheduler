// The shortest complete placement: publish one candidate, schedule a workload on
// it, commit its device, and hand the plan over for execution. The candidate is
// synthetic; nothing here is measured.
#include <fabric_scheduler/scheduler.hpp>
#include <fabric_scheduler/adapters/dependency.hpp>
#include <fabric_scheduler/adapters/execution.hpp>
#include <fabric_scheduler/adapters/resource_broker.hpp>
#include <cstdio>
#include <vector>

using namespace fabric;

namespace {

// Grants every bundle: this example has one workload.
class GrantingBroker final : public ResourceBroker {
public:
    ResourceCommitResult commit(const std::vector<ResourceClaim>& claims) override {
        std::printf("broker: %zu device(s) committed\n", claims.size());
        ResourceCommitResult r;
        r.succeeded = true;
        r.commitmentToken = "example";
        return r;
    }
    void release(const std::string&) override {}
};

Candidate single_device() {
    Candidate c;
    c.candidateId = CandidateId(1);
    c.candidateGeneration = CandidateGeneration(1);
    c.workerId = WorkerId(1);
    c.workerBootId = WorkerBootId(1);
    c.sourceId = SourceId(1);
    c.sourceBootId = SourceBootId(1);
    c.provenance = Provenance::Synthetic;
    DeviceBinding b;
    b.deviceId = DeviceId(1);
    b.deviceGeneration = DeviceGeneration(1);
    b.resourceId = ResourceId(1);
    b.resourceGeneration = ResourceGeneration(1);
    b.nodeId = NodeId(1);
    b.nodeGeneration = NodeGeneration(1);
    b.capability = AcceleratorClass::Cuda;
    b.capabilityCurrent = true;
    b.capabilityGeneration = CapabilityGeneration(1);
    c.bindings.push_back(b);
    c.capacity.generation = CapacityGeneration(1);
    c.capacity.vramTotal = c.capacity.vramAvailable = 16_GiB;
    c.capacity.hostMemoryAvailable = 16_GiB;
    c.capacity.cpuAvailable = CoreCount(8);
    c.capacity.provenance = Provenance::Synthetic;
    c.health.generation = HealthGeneration(1);
    c.health.ready = true;
    c.health.provenance = Provenance::Synthetic;
    return c;
}

SchedulingRequest workload() {
    SchedulingRequest r;
    r.requestId = SchedulingRequestId(1);
    r.generation = SchedulingRequestGeneration(1);
    r.demand.demandId = WorkloadDemandId(1);
    r.demand.demandGeneration = WorkloadDemandGeneration(1);
    r.demand.workloadId = WorkloadId(1);
    r.demand.workloadGeneration = WorkloadGeneration(1);
    r.demand.accelerator.capability = AcceleratorClass::Cuda;
    r.demand.accelerator.minimumCount = CoreCount(1);
    r.demand.accelerator.vramPerDevice = 8_GiB;
    r.demand.memory.hostMemory = 1_GiB;
    r.demand.cpuRequired = CoreCount(2);
    return r;
}

}  // namespace

int main() {
    Scheduler::Config cfg;
    cfg.policy.generation = PolicyGeneration(1);
    Scheduler scheduler(cfg);
    scheduler.ingest_candidate(single_device());

    AlwaysReadyDependency dependencies;
    const PlacementDecision d = scheduler.schedule(workload(), &dependencies);
    std::printf("schedule: %s\n", d.summary.c_str());
    if (!d.producedPlan) return 1;

    GrantingBroker broker;
    if (!scheduler.commit(d.plan.planId, broker).succeeded) return 1;
    ReferenceExecutionAdapter execution(scheduler.current_authority());
    if (!scheduler.handoff(d.plan.planId, execution).authorized) return 1;
    std::printf("plan %llu is %s\n", (unsigned long long)d.plan.planId.value(),
                to_string(scheduler.plan_state(d.plan.planId)));
    return scheduler.plan_state(d.plan.planId) == PlacementLifecycleState::ACTIVE ? 0 : 1;
}
