#pragma once
// Host capacity of this machine as the operating system reports it now.
#include "fabric_scheduler/candidate.hpp"
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#ifdef ERROR
#undef ERROR
#endif
#include <algorithm>
#include <thread>

// Fills everything but the VRAM; false when the system does not tell.
inline bool measure_host_capacity(fabric::CapacityEvidence& capacity) {
    MEMORYSTATUSEX memory{};
    memory.dwLength = sizeof(memory);
    ULARGE_INTEGER disk{};
    const unsigned cores = std::thread::hardware_concurrency();
    if (!GlobalMemoryStatusEx(&memory) || !GetDiskFreeSpaceExW(nullptr, &disk, nullptr, nullptr) || cores == 0) return false;
    capacity.hostMemoryAvailable = fabric::ByteCount(memory.ullAvailPhys);
    // Pinned pages come out of the physical memory that is available.
    capacity.pinnedMemoryAvailable = fabric::ByteCount(memory.ullAvailPhys / 2);
    capacity.cpuAvailable = fabric::CoreCount(cores);
    capacity.storageAvailable = fabric::ByteCount(disk.QuadPart);
    return true;
}
