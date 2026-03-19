# Copyright (c) ByteDance Ltd. and/or its affiliates.
# SPDX-License-Identifier: Apache-2.0

if(BOLT_ENABLE_VORTEX AND ${BOLT_BUILD_TESTING})
  add_executable(bolt_dwio_vortex_reader_test VortexReaderTest.cpp)
  target_link_libraries(bolt_dwio_vortex_reader_test
    bolt_dwio_vortex_native_reader
    bolt_dwio_vortex_reader
    bolt_dwio_vortex_native_writer
    bolt_dwio_vortex_writer
    bolt_link_libs
    bolt_arrow_bridge
    bolt_testutils
    vortex_ffi_wrapper
    Folly::folly
    gtest
    gtest_main)
  add_test(NAME vortex_reader_test COMMAND bolt_dwio_vortex_reader_test)

  add_executable(bolt_dwio_vortex_writer_test VortexWriterTest.cpp)
  target_link_libraries(bolt_dwio_vortex_writer_test
    bolt_dwio_vortex_native_reader
    bolt_dwio_vortex_reader
    bolt_dwio_vortex_native_writer
    bolt_dwio_vortex_writer
    bolt_link_libs
    bolt_arrow_bridge
    bolt_testutils
    vortex_ffi_wrapper
    Folly::folly
    gtest
    gtest_main)
  add_test(NAME vortex_writer_test COMMAND bolt_dwio_vortex_writer_test)
endif()
