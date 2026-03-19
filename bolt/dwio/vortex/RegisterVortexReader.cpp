/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#include "bolt/dwio/vortex/RegisterVortexReader.h"
#ifdef BOLT_ENABLE_VORTEX
#include "bolt/dwio/vortex/reader/VortexReader.h"
using bytedance::bolt::vortex::reader::VortexReaderFactory;
#endif
namespace bytedance::bolt::vortex {
void registerVortexReaderFactory() {
#ifdef BOLT_ENABLE_VORTEX
  dwio::common::registerReaderFactory(
      std::make_shared<VortexReaderFactory>());
#endif
}

void unregisterVortexReaderFactory() {
#ifdef BOLT_ENABLE_VORTEX
  dwio::common::unregisterReaderFactory(dwio::common::FileFormat::VORTEX);
#endif
}

} // namespace bytedance::bolt::vortex
