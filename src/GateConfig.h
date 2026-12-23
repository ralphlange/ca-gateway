#ifndef GATE_CONFIG_H
#define GATE_CONFIG_H
// Gateway configuration: the p4p-style JSON file (gateLoadConfig, GateConfig.cpp), pvlist files
// (GateConfig.cpp), and the C++ entry points GateLogic.cpp offers to apply them. The iocsh
// commands (gate_db_interface.h) are thin wrappers around the same entry points.
#include <map>
#include <string>
#include <vector>
#ifndef PCRE2_CODE_UNIT_WIDTH
#define PCRE2_CODE_UNIT_WIDTH 8
#endif
#include <pcre2.h>

// One route: a pvlist line, an entry of a server's JSON "pvs", or a gateAddPV/gateAddDeny.
struct GateRouteSpec {
    bool deny = false;
    std::string pattern;        // regular expression, must match the whole name
    // ALLOW/ALIAS:
    std::string client;         // empty: all of the server's clients, first to connect wins
    std::string asg = "DEFAULT";
    int asl = 0;
    std::string target;         // PCRE2 substitution ("$1"/"${1}"); empty: same name (ALLOW)
    // DENY: empty = blanket; else DENY FROM these hosts (names or addresses)
    std::vector<std::string> hosts;
};

struct GateClientSpec {
    std::string name;
    std::string addrlist;
    bool autoaddrlist = true;
    int port = 0;               // "serverport"; 0: EPICS_CA_SERVER_PORT's default
    // "EPICS_CA_*" keys, as p4p's "EPICS_PVA_*" client keys: set, verbatim, while the client's
    // CA context is created, after (so overriding) the settings above.
    std::map<std::string, std::string> env;
};

struct GateServerSpec {
    std::string name;
    std::vector<std::string> interfaces; // empty: 0.0.0.0
    std::vector<std::string> clients;
    std::string addrlist;                // beacon destinations
    bool autoaddrlist = true;            // automatic beacon destinations
    std::vector<std::string> ignoreaddr;
    int port = 0;                        // "serverport"; 0: from the environment
    bool getcache = false;               // "getcache": gets from the cache, not the IOC
    double getholdoff = 0;               // "getholdoff": seconds between forwarded gets of a PV
    // rsrv's settings for all servers ("EPICS_CAS_BEACON_PERIOD", ...), from "EPICS_CA*" keys,
    // as p4p's "EPICS_PVA*" server keys; set when rsrv starts. (Keys for the settings above
    // are read into them.)
    std::map<std::string, std::string> env;
};

// --- GateLogic.cpp
bool gate_create_client(const GateClientSpec& spec, std::string& err);
bool gate_create_server(const GateServerSpec& spec, std::string& err);
// Checks new servers (interfaces, ports, names) against the existing ones and each other.
bool gate_check_servers(const std::vector<GateServerSpec>& specs, std::vector<std::string>& errors);
bool gate_add_routes(const std::string& server, const std::vector<GateRouteSpec>& specs, std::string& err);
bool gate_init_stats(const std::string& server, const std::string& prefix,
                     const std::string& as_group, std::string& err);
bool gate_load_access_file(const std::string& filename, std::string& err);
bool gate_client_defined(const std::string& name);
bool gate_server_defined(const std::string& name);
bool gate_is_started();
void gate_set_read_only(bool readOnly);
// Compiles `pattern` as a whole-name match; null (and `err`) if it doesn't compile.
pcre2_code* gate_compile_pattern(const std::string& pattern, int* captures, std::string& err);
// Whether `target` (PCRE2 substitution, may be empty) is valid for `pattern`; else sets `err`.
bool gate_check_target(const std::string& pattern, const std::string& target, std::string& err);

// --- GateConfig.cpp
bool gate_read_file(const std::string& path, std::string& content);
// Parses pvlist text (p4p's dialect of the CA Gateway pvlist format) into routes, in file
// order. Returns false with one message per bad line in `errors`; `source` names the text in
// those messages.
bool gate_parse_pvlist(const std::string& text, const std::string& source,
                       std::vector<GateRouteSpec>& routes, std::vector<std::string>& errors);
#endif
