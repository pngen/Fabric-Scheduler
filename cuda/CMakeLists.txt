# CUDA proof binaries. Built only when FABRIC_BUILD_CUDA=ON and nvcc is present.
# The .cu is compiled with nvcc via a custom command (NMake/VS CUDA toolset is
# not registered for the BuildTools install), then linked into the host target.
set(_fabric_cuda_default "C:/Program Files/NVIDIA GPU Computing Toolkit/CUDA/v12.9")
if(NOT CUDAToolkit_ROOT AND EXISTS "${_fabric_cuda_default}")
  set(CUDAToolkit_ROOT "${_fabric_cuda_default}" CACHE PATH "CUDA toolkit root" FORCE)
endif()
find_package(CUDAToolkit QUIET)

if(NOT CUDAToolkit_FOUND OR NOT CUDAToolkit_NVCC_EXECUTABLE)
  message(STATUS "No CUDA toolkit: the CUDA proof binaries are not built")
  return()
endif()

# The object is built per configuration with the C runtime of that
# configuration: a Debug executable cannot link an object compiled against the
# release runtime (LNK2038).
set(CU_OBJ_DIR "${CMAKE_CURRENT_BINARY_DIR}/${CMAKE_CFG_INTDIR}")
set(CU_OBJ "${CU_OBJ_DIR}/fabric_cuda.obj")
add_custom_command(
  OUTPUT "${CU_OBJ}"
  COMMAND "${CMAKE_COMMAND}" -E make_directory "${CU_OBJ_DIR}"
  COMMAND "${CUDAToolkit_NVCC_EXECUTABLE}"
          -x cu -c "${CMAKE_CURRENT_SOURCE_DIR}/src/fabric_cuda.cu" -o "${CU_OBJ}"
          -std=c++17 -gencode arch=compute_120,code=sm_120 -DWIN32 -D_WINDOWS
          -Xcompiler=/EHsc -Xcompiler=/W4 -Xcompiler=$<IF:$<CONFIG:Debug>,/MDd,/MD>
          -I"${CMAKE_CURRENT_SOURCE_DIR}/include"
  DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/src/fabric_cuda.cu"
  COMMENT "nvcc fabric_cuda.cu")

# One target owns the generated object. Listing the object as a source of both
# executables attached the nvcc rule to each of them, and a parallel build ran
# it twice at once on the same output file.
add_library(fabric_cuda_object STATIC "${CU_OBJ}")
set_target_properties(fabric_cuda_object PROPERTIES LINKER_LANGUAGE CXX)

add_executable(cuda_proof src/cuda_proof.cpp)
target_link_libraries(cuda_proof PRIVATE FabricScheduler::FabricScheduler fabric_cuda_object CUDA::cudart)
target_include_directories(cuda_proof PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/include")
if(MSVC)
  target_compile_options(cuda_proof PRIVATE /W4)
endif()
add_test(NAME cuda_proof COMMAND cuda_proof)
set_tests_properties(cuda_proof PROPERTIES RESOURCE_LOCK gpu)

add_executable(cuda_worker src/cuda_worker_main.cpp)
target_link_libraries(cuda_worker PRIVATE FabricScheduler::FabricScheduler fabric_cuda_object CUDA::cudart)
target_include_directories(cuda_worker PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/include" "${PROJECT_SOURCE_DIR}/tools")
if(MSVC)
  target_compile_options(cuda_worker PRIVATE /W4)
endif()

# Integrated real CUDA worker-death scheduling proof driver. Host-only (it spawns
# the coordinator and CUDA worker OS processes), so it links the library but not
# the CUDA runtime directly.
if(FABRIC_BUILD_TOOLS)
  add_executable(cuda_worker_death_proof src/cuda_worker_death_proof.cpp)
  target_link_libraries(cuda_worker_death_proof PRIVATE FabricScheduler::FabricScheduler)
  target_include_directories(cuda_worker_death_proof PRIVATE "${PROJECT_SOURCE_DIR}/tests")
  target_compile_definitions(cuda_worker_death_proof PRIVATE
    FABRIC_COORDINATOR_EXE="$<TARGET_FILE:coordinator_main>"
    FABRIC_CUDA_WORKER_EXE="$<TARGET_FILE:cuda_worker>")
  add_dependencies(cuda_worker_death_proof coordinator_main cuda_worker)
  add_test(NAME cuda_worker_death_proof COMMAND cuda_worker_death_proof)
  set_tests_properties(cuda_worker_death_proof PROPERTIES RESOURCE_LOCK gpu)
endif()
