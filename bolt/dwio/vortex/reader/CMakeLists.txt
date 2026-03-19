# Copyright (c) ByteDance Ltd. and/or its affiliates.
# SPDX-License-Identifier: Apache-2.0

if(BOLT_ENABLE_VORTEX)
  bolt_add_library(bolt_dwio_vortex_native_reader
    VortexReader.cpp
    FilterSerializer.cpp)
  target_link_libraries(bolt_dwio_vortex_native_reader
    bolt_dwio_common
    bolt_arrow_bridge
    vortex_ffi_wrapper)
endif()
