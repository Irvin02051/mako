#include "lib/multi_transport_manager.h"

namespace mako {

MultiTransportManager::MultiTransportManager() : running_(false) {}
MultiTransportManager::~MultiTransportManager() {
    StopAll();
}

bool MultiTransportManager::InitializeAll(const std::string&, const std::vector<int>&,
                                          const std::string&, const std::string&,
                                          uint8_t, uint8_t, uint8_t, uint8_t) {
    transports_.clear();
    return true;
}

void MultiTransportManager::RunAll() {
    running_.store(true);
}

void MultiTransportManager::StopAll() {
    running_.store(false);
}

FastTransport* MultiTransportManager::GetTransport(int) {
    return nullptr;
}

} // namespace mako
