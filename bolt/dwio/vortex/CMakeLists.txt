# Copyright (c) ByteDance Ltd. and/or its affiliates.
# SPDX-License-Identifier: Apache-2.0

if(BOLT_ENABLE_VORTEX)
  add_subdirectory(ffi)
  add_subdirectory(reader)
  add_subdirectory(writer)
  if(${BOLT_BUILD_TESTING})
    add_subdirectory(tests)
  endif()
endif()

bolt_add_library(bolt_dwio_vortex_reader RegisterVortexReader.cpp)
bolt_add_library(bolt_dwio_vortex_writer RegisterVortexWriter.cpp)

if(BOLT_ENABLE_VORTEX)
  target_link_libraries(bolt_dwio_vortex_reader bolt_dwio_vortex_native_reader)
  target_link_libraries(bolt_dwio_vortex_writer bolt_dwio_vortex_native_writer)
endif()
