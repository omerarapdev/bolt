/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 */

#include "bolt/dwio/vortex/RegisterVortexWriter.h"
#ifdef BOLT_ENABLE_VORTEX
#include "bolt/dwio/vortex/writer/VortexWriter.h"
using bytedance::bolt::vortex::writer::VortexWriterFactory;
#endif
namespace bytedance::bolt::vortex {
void registerVortexWriterFactory() {
#ifdef BOLT_ENABLE_VORTEX
  dwio::common::registerWriterFactory(
      std::make_shared<VortexWriterFactory>());
#endif
}

void unregisterVortexWriterFactory() {
#ifdef BOLT_ENABLE_VORTEX
  dwio::common::unregisterWriterFactory(dwio::common::FileFormat::VORTEX);
#endif
}

} // namespace bytedance::bolt::vortex
