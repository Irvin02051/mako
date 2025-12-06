#include <cstdint>
#include <functional>
#include <map>
#include <queue>
#include <string>
#include <tuple>
#include <vector>

std::vector<std::string> setup(int, char**) { return {}; }
int setup2(int, int) { return 0; }
std::map<std::string, std::string> getHosts(std::string) { return {}; }
int get_outstanding_logs(uint32_t) { return 0; }
int shutdown_paxos() { return 0; }
void microbench_paxos() {}
void register_for_follower(std::function<void(const char*, int)>, uint32_t) {}
void register_for_follower_par_id(std::function<void(const char*&, int, int)>, uint32_t) {}
void register_for_follower_par_id_return(
    std::function<int(const char*&, int, int, int, std::queue<std::tuple<int, int, int, int, const char *>> &)>,
    uint32_t) {}
void register_for_leader(std::function<void(const char*, int)>, uint32_t) {}
void register_leader_election_callback(std::function<void(int)>) {}
void register_for_leader_par_id(std::function<void(const char*&, int, int)>, uint32_t) {}
void register_for_leader_par_id_return(
    std::function<int(const char*&, int, int, int, std::queue<std::tuple<int, int, int, int, const char *>> &)>,
    uint32_t) {}
void submit(const char*, int, uint32_t) {}
void add_log(const char*, int, uint32_t) {}
void add_log_without_queue(const char*, int, uint32_t) {}
void add_log_to_nc(const char*, int, uint32_t, int) {}
void wait_for_submit(uint32_t) {}
void microbench_paxos_queue() {}
void pre_shutdown_step() {}
int get_epoch() { return 0; }
void set_epoch(int) {}
void upgrade_p1_to_leader() {}

void nc_setup_server(int, std::string) {}
std::vector<std::vector<int>>* nc_get_new_order_requests(int) { return nullptr; }
std::vector<std::vector<int>>* nc_get_payment_requests(int) { return nullptr; }
std::vector<std::vector<int>>* nc_get_delivery_requests(int) { return nullptr; }
std::vector<std::vector<int>>* nc_get_order_status_requests(int) { return nullptr; }
std::vector<std::vector<int>>* nc_get_stock_level_requests(int) { return nullptr; }
std::vector<std::vector<int>>* nc_get_read_requests(int) { return nullptr; }
std::vector<std::vector<int>>* nc_get_rmw_requests(int) { return nullptr; }
