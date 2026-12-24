// worker_main.cpp
// Reference distributed worker for the Fabric Scheduler multiprocess proof.
// Connects to the coordinator over framed loopback TCP, registers, publishes a
// deterministic scenario candidate, then idles (keeping the connection open) so
// the coordinator observes the worker as alive until the process is killed.
#include "fabric_scheduler/net.hpp"
#include "fabric_scheduler/protocol.hpp"
#include "fabric_scheduler/persistence.hpp"
#include "fabric_scheduler/coding.hpp"
#include "arguments.hpp"

#include <chrono>
#include <cstdint>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

using namespace fabric;

namespace {

// Deterministic candidate factory.       numa  pcie  vram   stateLocal  congestion
//   A  (local)      :                    0     1    16GiB  true        0.00
//   B  (remote)     :                    2     3     8GiB  false       0.00
//   A2 (local + sat):                    0     1    16GiB  true        0.95, gen 2
Candidate make_scenario_candidate(std::uint64_t boot, const std::string& scenario) {
    const bool isB = (scenario == "B");
    const bool isA2 = (scenario == "A2");

    Candidate c;
    c.candidateId = CandidateId(boot);
    c.candidateGeneration = CandidateGeneration(1);
    c.workerId = WorkerId(boot);
    c.workerBootId = WorkerBootId(boot);
    c.sourceId = SourceId(boot + 5000);
    c.sourceBootId = SourceBootId(100000 + boot);
    c.provenance = Provenance::Reported;

    DeviceBinding b;
    b.deviceId = DeviceId(boot);
    b.deviceGeneration = DeviceGeneration(1);
    b.resourceId = ResourceId(boot);
    b.resourceGeneration = ResourceGeneration(1);
    b.nodeId = NodeId(1);
    b.nodeGeneration = NodeGeneration(1);
    b.memoryDomainId = MemoryDomainId(1);
    b.memoryDomainGeneration = MemoryDomainGeneration(1);
    b.nicId = NicId(boot + 100);
    b.nicGeneration = NicGeneration(1);
    b.storageId = StorageEndpointId(1);
    b.storageGeneration = StorageEndpointGeneration(1);
    b.cpuDomainId = CpuDomainId(1);
    b.cpuDomainGeneration = CpuDomainGeneration(1);
    b.pcieRoot = "root-" + std::to_string(boot);
    b.sharesPcieRoot = false;
    b.capability = AcceleratorClass::Cuda;
    b.cudaCompatibility = 120;
    b.capabilityCurrent = true;
    b.capabilityGeneration = CapabilityGeneration(1);
    c.bindings.push_back(std::move(b));

    c.capacity.generation = CapacityGeneration(1);
    c.capacity.vramTotal = 16_GiB;
    c.capacity.vramUsed = ByteCount(0);
    c.capacity.vramAvailable = isB ? 8_GiB : 16_GiB;
    c.capacity.hostMemoryAvailable = 16_GiB;
    c.capacity.pinnedMemoryAvailable = 4_GiB;
    c.capacity.cpuAvailable = CoreCount(8);
    c.capacity.storageAvailable = 128_GiB;
    c.capacity.nicBandwidthAvailable = 400_GiB;
    c.capacity.contiguousMemory = true;
    c.capacity.provenance = Provenance::Synthetic;

    c.health.generation = HealthGeneration(1);
    c.health.ready = true;
    c.health.healthScore = 1.0;
    c.health.provenance = Provenance::Reported;

    c.reservation.generation = ReservationGeneration(1);
    c.reservation.provenance = Provenance::Reported;

    c.congestion.generation = isA2 ? CongestionGeneration(2) : CongestionGeneration(1);
    c.congestion.congestion = isA2 ? 0.95 : 0.0;
    c.congestion.residualBandwidth = isA2 ? 0.1 : 1.0;
    c.congestion.bandwidthNominal = ByteCount(0);
    c.congestion.bottleneck.clear();
    c.congestion.provenance = Provenance::Synthetic;

    c.locality.topologyGeneration = TopologyGeneration(1);
    c.locality.numaDistance = isB ? 2 : 0;
    c.locality.pcieHops = isB ? 3 : 1;
    c.locality.sharesPcieRoot = false;
    c.locality.nicDistance = isB ? 2 : 0;
    c.locality.storageDistance = isB ? 2 : 0;
    c.locality.topologyGroup = "group-1";
    c.locality.provenance = Provenance::Reported;

    c.communication.planGeneration = CommunicationPlanGeneration(1);
    c.communication.estimatedCost = Cost(isB ? 0.3 : 0.0);
    c.communication.derivedPathCost = Cost(isB ? 0.2 : 0.0);
    c.communication.collectiveCost = Cost(0.0);
    c.communication.pathFeasible = true;
    c.communication.planId = "ref";
    c.communication.provenance = Provenance::Derived;

    c.residency.residencyGeneration = ResidencyGeneration(1);
    c.residency.modelResident = true;
    c.residency.adapterResident = false;
    c.residency.stateLocal = !isB;
    c.residency.moveBytes = isB ? 512_MiB : ByteCount(0);
    c.residency.moveSource = isB ? "src" : "";
    c.residency.provenance = Provenance::Reported;

    c.policyGeneration = PolicyGeneration(1);
    c.memoryMovementCost = Cost(isB ? 0.4 : 0.0);
    return c;
}

// Sends one request and tells whether the coordinator accepted it.
bool accepted(TcpChannel& ch, const std::string& name, MessageType type, std::vector<std::byte> payload) {
    ch.send_frame(type, payload);
    const auto [answer, body] = ch.recv_frame();
    if (answer == type) return true;
    std::cerr << "worker " << name << ": " << to_string(type) << " was refused";
    if (answer == MessageType::ERROR) {
        ByteReader r(body);
        (void)r.get_u16();
        std::cerr << ": " << r.get_string();
    }
    std::cerr << std::endl;
    return false;
}

int run(std::uint16_t port, const std::string& name, std::uint64_t boot, const std::string& scenario, std::uint64_t waitMs) {
    WinsockInit winsock;
    auto channel = TcpChannel::connect("127.0.0.1", port);
    if (!channel) {
        std::cerr << "worker " << name << ": connect to coordinator failed\n";
        return 1;
    }
    TcpChannel ch = std::move(*channel);

    // REGISTER (workerId, bootId, name).
    {
        ByteWriter w;
        w.put_u64(boot);
        w.put_u64(boot);
        w.put_string(name);
        if (!accepted(ch, name, MessageType::REGISTER, w.take())) return 1;
    }

    if (waitMs > 0) std::this_thread::sleep_for(std::chrono::milliseconds(waitMs));

    // Publish the scenario candidate (PUBLISH_RESOURCE carries the whole
    // candidate snapshot).
    {
        ByteWriter w;
        encode_candidate_record(w, make_scenario_candidate(boot, scenario));
        if (!accepted(ch, name, MessageType::PUBLISH_RESOURCE, w.take())) return 1;
    }
    std::cout << "PUBLISHED " << name << std::endl;

    // Keep the connection open so the coordinator sees the worker as alive.
    try {
        while (ch.recv_frame().first != MessageType::SHUTDOWN) {}
    } catch (const FabricError&) {
        // The coordinator is gone.
    }
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    std::uint16_t port = 0;
    std::string name = "worker";
    std::uint64_t boot = 0;
    std::string mode;
    std::string scenario;
    std::uint64_t waitMs = 0;
    const char* const usage =
        "usage: worker_main --port <p> --boot <b> [--name <n>] [--mode <A|B|A2>] [--scenario <A|B|A2>] [--wait-ms <ms>]\n";

    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (a == "--help") {
            std::cout << usage;
            return 0;
        }
        const char* const v = i + 1 < argc ? argv[++i] : nullptr;
        bool good = v != nullptr;
        if (good && a == "--port") good = fabric_tools::parse_number(v, port);
        else if (good && a == "--boot") good = fabric_tools::parse_number(v, boot);
        else if (good && a == "--wait-ms") good = fabric_tools::parse_number(v, waitMs);
        else if (good && a == "--name") name = v;
        else if (good && a == "--mode") mode = v;
        else if (good && a == "--scenario") scenario = v;
        else good = false;
        if (!good) {
            std::cerr << usage;
            return 2;
        }
    }

    if (scenario.empty()) scenario = mode;
    if (scenario.empty()) scenario = "A";
    if (port == 0 || boot == 0 || (scenario != "A" && scenario != "B" && scenario != "A2")) {
        std::cerr << usage;
        return 2;
    }
    try {
        return run(port, name, boot, scenario, waitMs);
    } catch (const std::exception& e) {
        std::cerr << "worker " << name << ": " << e.what() << std::endl;
        return 1;
    }
}
