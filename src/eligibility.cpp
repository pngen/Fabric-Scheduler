#include "fabric_scheduler/eligibility.hpp"
#include "fabric_scheduler/request.hpp"
#include "fabric_scheduler/candidate.hpp"
#include "fabric_scheduler/adapters/dependency.hpp"
#include "fabric_scheduler/policy.hpp"
#include <algorithm>
#include <cstdint>
#include <set>

namespace fabric {

namespace {

// Saturating multiply so a hostile demand cannot wrap into a pass.
ByteCount saturating_mul(ByteCount a, CoreCount b) {
    if (a.value() == 0 || b.value() == 0) return ByteCount(0);
    const std::uint64_t lim = 0xFFFFFFFFFFFFFFFFull;
    if (a.value() > lim / b.value()) return ByteCount(lim);
    return ByteCount(a.value() * b.value());
}

EligibilityResult reject(EligibilityStatus status, std::string reason,
                         RankFactorKind factor, ResourceKind bottleneck) {
    EligibilityResult r;
    r.status = status;
    r.reason = std::move(reason);
    r.rejectedFactor = factor;
    r.bottleneckResource = bottleneck;
    return r;
}

bool serves(const DeviceBinding& b, const AcceleratorRequirement& accel) {
    return b.capability == accel.capability && b.capabilityCurrent &&
           (!accel.capabilityGeneration.is_valid() || b.capabilityGeneration == accel.capabilityGeneration);
}

}  // namespace

std::vector<DeviceBinding> select_bindings(const DemandProfile& demand, const Candidate& candidate) {
    const auto& accel = demand.accelerator;
    const std::size_t wanted = accel.targetCount.value() > 0 ? accel.targetCount.value() : accel.minimumCount.value();
    std::vector<bool> taken(candidate.bindings.size(), false);
    std::set<NodeId> nodes;
    std::size_t count = 0;
    const int passes = demand.failureDomains.avoidColocation ? 1 : 2;
    for (int pass = 0; pass < passes; ++pass) {
        for (std::size_t i = 0; i < candidate.bindings.size() && count < wanted; ++i) {
            const DeviceBinding& b = candidate.bindings[i];
            if (taken[i] || !serves(b, accel)) continue;
            if (pass == 0 && !nodes.insert(b.nodeId).second) continue;
            taken[i] = true;
            ++count;
        }
    }
    std::vector<DeviceBinding> out;
    out.reserve(count);
    for (std::size_t i = 0; i < candidate.bindings.size(); ++i)
        if (taken[i]) out.push_back(candidate.bindings[i]);
    return out;
}

EligibilityResult HardFilter::evaluate(const SchedulingRequest& request,
                                       const Candidate& candidate,
                                       const DependencyView* dependency,
                                       const PolicyVeto* policy) const {
    const auto& demand = request.demand;
    const auto& accel = demand.accelerator;

    // --- insufficient evidence --------------------------------------------
    // A candidate that cannot prove the demanded compute capability must never
    // be treated as eligible.
    if (accel.minimumCount.value() > 0 && candidate.bindings.empty()) {
        return reject(EligibilityStatus::INSUFFICIENT_EVIDENCE,
                      "candidate exposes no accelerator binding for a demanded compute workload",
                      RankFactorKind::AcceleratorFit, ResourceKind::Accelerator);
    }
    if (candidate.capacity.provenance == Provenance::Unknown) {
        return reject(EligibilityStatus::INSUFFICIENT_EVIDENCE,
                      "candidate capacity evidence provenance is UNKNOWN",
                      RankFactorKind::ResourceHeadroom, ResourceKind::Accelerator);
    }
    if (candidate.health.provenance == Provenance::Unknown) {
        return reject(EligibilityStatus::INSUFFICIENT_EVIDENCE,
                      "candidate health evidence provenance is UNKNOWN",
                      RankFactorKind::HealthMargin, ResourceKind::CpuCore);
    }

    // --- capability --------------------------------------------------------
    if (accel.minimumCount.value() > 0) {
        std::uint64_t matching = 0;
        for (const auto& b : candidate.bindings) {
            if (serves(b, accel)) ++matching;
        }
        if (matching == 0) {
            return reject(EligibilityStatus::REJECT_CAPABILITY,
                          "candidate does not expose a current required accelerator capability",
                          RankFactorKind::AcceleratorFit, ResourceKind::Accelerator);
        }
        // The minimum device count is a hard requirement, not a preference.
        if (matching < accel.minimumCount.value()) {
            return reject(EligibilityStatus::REJECT_CAPACITY,
                          "candidate exposes fewer required accelerators than the minimum count",
                          RankFactorKind::AcceleratorFit, ResourceKind::Accelerator);
        }
    }

    // --- capacity ----------------------------------------------------------
    if (accel.minimumCount.value() > 0) {
        ByteCount requiredVram = accel.aggregateVram.value() > 0
            ? accel.aggregateVram
            : saturating_mul(accel.vramPerDevice, accel.minimumCount);
        if (candidate.capacity.vramAvailable.value() < requiredVram.value()) {
            return reject(EligibilityStatus::REJECT_CAPACITY,
                          "candidate VRAM available is below required VRAM",
                          RankFactorKind::VramHeadroom, ResourceKind::Accelerator);
        }
    }
    if (candidate.capacity.cpuAvailable.value() < demand.cpuRequired.value()) {
        return reject(EligibilityStatus::REJECT_CAPACITY,
                      "candidate CPU capacity is below required CPU count",
                      RankFactorKind::CpuHeadroom, ResourceKind::CpuCore);
    }
    if (candidate.capacity.hostMemoryAvailable.value() < demand.memory.hostMemory.value()) {
        return reject(EligibilityStatus::REJECT_CAPACITY,
                      "candidate host memory available is below required host memory",
                      RankFactorKind::ResourceHeadroom, ResourceKind::HostMemory);
    }

    // --- memory (pinned) ---------------------------------------------------
    if (candidate.capacity.pinnedMemoryAvailable.value() < demand.memory.pinnedMemory.value()) {
        return reject(EligibilityStatus::REJECT_MEMORY,
                      "candidate pinned memory available is below required pinned memory",
                      RankFactorKind::PinnedMemoryHeadroom, ResourceKind::PinnedMemory);
    }

    // --- contiguity --------------------------------------------------------
    if (accel.requiresContiguousMemory && !candidate.capacity.contiguousMemory) {
        return reject(EligibilityStatus::REJECT_CONTIGUITY,
                      "candidate cannot provide contiguous memory",
                      RankFactorKind::ResourceHeadroom, ResourceKind::HostMemory);
    }

    // --- health ------------------------------------------------------------
    if (!candidate.health.ready) {
        return reject(EligibilityStatus::REJECT_HEALTH,
                      "candidate resource is not health-ready" +
                          (candidate.health.degradationReason.empty()
                               ? std::string()
                               : ": " + candidate.health.degradationReason),
                      RankFactorKind::HealthMargin, ResourceKind::CpuCore);
    }

    // --- network -----------------------------------------------------------
    if (demand.network.requireNic || demand.network.bandwidth.value() > 0) {
        bool hasNic = false;
        for (const auto& b : candidate.bindings) {
            if (b.nicId.is_valid() && b.nicGeneration.is_valid()) { hasNic = true; break; }
        }
        if (!hasNic) {
            return reject(EligibilityStatus::REJECT_NETWORK,
                          "candidate exposes no NIC binding while network is required",
                          RankFactorKind::NicLocality, ResourceKind::Nic);
        }
        if (candidate.capacity.nicBandwidthAvailable.value() < demand.network.bandwidth.value()) {
            return reject(EligibilityStatus::REJECT_NETWORK,
                          "candidate NIC bandwidth is below required bandwidth",
                          RankFactorKind::ResidualBandwidth, ResourceKind::Nic);
        }
    }

    // --- communication path ------------------------------------------------
    if (demand.communication != CommunicationPattern::None && !candidate.communication.pathFeasible) {
        return reject(EligibilityStatus::REJECT_NETWORK,
                      "candidate has no feasible communication path for the required pattern",
                      RankFactorKind::CommunicationCost, ResourceKind::LinkBandwidth);
    }

    // --- storage -----------------------------------------------------------
    if (candidate.capacity.storageAvailable.value() < demand.storage.capacity.value()) {
        return reject(EligibilityStatus::REJECT_STORAGE,
                      "candidate storage available is below required storage",
                      RankFactorKind::StorageLocality, ResourceKind::Storage);
    }
    if (demand.storage.requireLocal && !candidate.residency.stateLocal) {
        return reject(EligibilityStatus::REJECT_STORAGE,
                      "candidate does not provide local storage for required state",
                      RankFactorKind::StorageLocality, ResourceKind::Storage);
    }

    // --- residency ---------------------------------------------------------
    if (demand.residency.requireModelResident && !candidate.residency.modelResident) {
        return reject(EligibilityStatus::REJECT_STORAGE,
                      "required model is not resident on the candidate",
                      RankFactorKind::ModelResidency, ResourceKind::ModelResidency);
    }
    if (demand.residency.requireAdapterResident && !candidate.residency.adapterResident) {
        return reject(EligibilityStatus::REJECT_STORAGE,
                      "required adapter is not resident on the candidate",
                      RankFactorKind::AdapterResidency, ResourceKind::ModelResidency);
    }
    if (demand.residency.requireStateLocal && !candidate.residency.stateLocal) {
        return reject(EligibilityStatus::REJECT_STORAGE,
                      "required state is not local to the candidate",
                      RankFactorKind::ReusableStateLocality, ResourceKind::Storage);
    }
    if (demand.maximumMovementCost.value() > 0 &&
        candidate.residency.moveBytes.value() > demand.maximumMovementCost.value()) {
        return reject(EligibilityStatus::REJECT_STORAGE,
                      "state movement for the candidate exceeds the maximum movement cost",
                      RankFactorKind::CheckpointMovementCost, ResourceKind::Storage);
    }

    // --- failure domain ----------------------------------------------------
    // A node is a failure domain; a device without a known node counts for none.
    const std::vector<DeviceBinding> chosen = select_bindings(demand, candidate);
    if (demand.failureDomains.avoidColocation && chosen.size() < accel.minimumCount.value()) {
        return reject(EligibilityStatus::REJECT_FAILURE_DOMAIN,
                      "candidate cannot place the minimum device count without colocation",
                      RankFactorKind::FailureDomainDiversification, ResourceKind::Accelerator);
    }
    if (demand.failureDomains.minimumDistinctDomains.value() > 0) {
        std::set<NodeId> domains;
        for (const auto& b : chosen.empty() ? candidate.bindings : chosen)
            if (b.nodeId.is_valid()) domains.insert(b.nodeId);
        if (domains.size() < demand.failureDomains.minimumDistinctDomains.value()) {
            return reject(EligibilityStatus::REJECT_FAILURE_DOMAIN,
                          "candidate spans fewer failure domains than required",
                          RankFactorKind::FailureDomainDiversification, ResourceKind::Accelerator);
        }
    }
    if (demand.failureDomains.avoidSingleRoot) {
        bool sharedRoot = candidate.locality.sharesPcieRoot;
        for (const auto& b : candidate.bindings) sharedRoot = sharedRoot || b.sharesPcieRoot;
        std::set<std::string> roots;
        for (const auto& b : chosen)
            if (!b.pcieRoot.empty() && !roots.insert(b.pcieRoot).second) sharedRoot = true;
        if (sharedRoot) {
            return reject(EligibilityStatus::REJECT_FAILURE_DOMAIN,
                          "candidate devices share a constrained root",
                          RankFactorKind::FailureDomainDiversification, ResourceKind::Accelerator);
        }
    }

    // --- reservation -------------------------------------------------------
    if (candidate.reservation.protectedResource) {
        return reject(EligibilityStatus::REJECT_RESERVATION,
                      "candidate resource is protected by a live reservation",
                      RankFactorKind::ReservationFit, ResourceKind::Accelerator);
    }

    // --- topology ----------------------------------------------------------
    if (demand.requiredTopologyGeneration.is_valid() &&
        candidate.locality.topologyGeneration != demand.requiredTopologyGeneration) {
        return reject(EligibilityStatus::REJECT_TOPOLOGY,
                      "candidate topology generation does not match required topology",
                      RankFactorKind::TopologyLocality, ResourceKind::LinkBandwidth);
    }

    // --- dependency --------------------------------------------------------
    if (dependency != nullptr && !dependency->ready(demand.demandId)) {
        auto r = reject(EligibilityStatus::REJECT_DEPENDENCY,
                        "dependencies not ready: " + dependency->unsatisfied(demand.demandId),
                        RankFactorKind::PolicyPreference, ResourceKind::CpuCore);
        r.dependencyGeneration = dependency->generation();
        return r;
    }

    // --- policy ------------------------------------------------------------
    if (policy != nullptr && !policy->allows(candidate)) {
        return reject(EligibilityStatus::REJECT_POLICY,
                      "policy veto: " + policy->reason(candidate),
                      RankFactorKind::PolicyPreference, ResourceKind::CpuCore);
    }

    EligibilityResult ok;
    ok.status = EligibilityStatus::ELIGIBLE;
    ok.reason = "candidate meets all hard constraints";
    return ok;
}

}  // namespace fabric
