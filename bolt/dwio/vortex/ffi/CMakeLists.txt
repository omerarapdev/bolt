# Copyright (c) ByteDance Ltd. and/or its affiliates.
# SPDX-License-Identifier: Apache-2.0

if(BOLT_ENABLE_VORTEX)
  corrosion_import_crate(MANIFEST_PATH ${CMAKE_CURRENT_SOURCE_DIR}/Cargo.toml)

  # Work around custom-labels crate (transitive dep of vortex-io) compiling C++
  # with the C compiler. Force C++ mode so aggregate initialization is accepted.
  corrosion_set_env_vars(vortex_bolt_ffi "CFLAGS=-xc++ -std=c++17")

  # Create an interface library for linking.
  add_library(vortex_ffi_wrapper INTERFACE)
  target_link_libraries(vortex_ffi_wrapper INTERFACE vortex_bolt_ffi)
  target_include_directories(vortex_ffi_wrapper
    INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)
endif()
