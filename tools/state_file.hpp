#pragma once
// Replaces the state file as a whole: a crash leaves the previous state or the
// complete new one, never a part of it.
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#ifdef ERROR
#undef ERROR
#endif
#include <filesystem>
#include <string>

namespace fabric_tools {

inline bool replace_file(const std::string& path, const std::string& bytes) {
    const std::filesystem::path target(path);
    std::filesystem::path tmp(target);
    tmp += "." + std::to_string(::GetCurrentProcessId()) + ".tmp";
    HANDLE h = ::CreateFileW(tmp.c_str(), GENERIC_WRITE, 0, nullptr, CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL, nullptr);
    if (h == INVALID_HANDLE_VALUE) return false;
    bool ok = true;
    for (std::size_t done = 0; ok && done < bytes.size();) {
        const std::size_t left = bytes.size() - done;
        const DWORD part = left > (1u << 30) ? (1u << 30) : static_cast<DWORD>(left);
        DWORD written = 0;
        ok = ::WriteFile(h, bytes.data() + done, part, &written, nullptr) != 0 && written == part;
        done += written;
    }
    ok = ::FlushFileBuffers(h) != 0 && ok;
    ok = ::CloseHandle(h) != 0 && ok;
    bool replaced = false;
    for (int attempt = 0; ok && !replaced && attempt < 200; ++attempt) {
        replaced = ::MoveFileExW(tmp.c_str(), target.c_str(), MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH) != 0;
        if (replaced) break;
        // Another process that has the file open delays the replacement.
        const DWORD code = ::GetLastError();
        if (code != ERROR_SHARING_VIOLATION && code != ERROR_ACCESS_DENIED) break;
        ::Sleep(10);
    }
    if (!replaced) ::DeleteFileW(tmp.c_str());
    return replaced;
}

}  // namespace fabric_tools
