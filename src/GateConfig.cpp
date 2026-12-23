// Gateway configuration files: the JSON configuration (gateLoadConfig), modeled on the p4p
// (pvAccess) gateway's -- top-level "clients" and "servers", each server listing the clients it
// may use, the interfaces it binds and its routes -- and pvlist files in p4p's dialect of the
// classic CA Gateway format. Everything is parsed and checked before anything is applied.
#include "gate_compat.h"
#include "gate_db_interface.h"
#include "GateConfig.h"
#include <yajl_parse.h>
#include <osiSock.h>
#include <cctype>
#include <cstdlib>
#include <fstream>
#include <iterator>
#include <map>
#include <set>
#include <sstream>
#include <utility>

bool gate_read_file(const std::string& path, std::string& content) {
    std::ifstream ifs(path.c_str(), std::ios::binary);
    if (!ifs.is_open()) return false;
    content.assign((std::istreambuf_iterator<char>(ifs)), std::istreambuf_iterator<char>());
    return true;
}

// --- pvlist ------------------------------------------------------------------------------
//
// The grammar and meaning follow p4p's PVList (p4p/asLib/pvlist.py):
//   # comment                         (whole lines only)
//   EVALUATION ORDER ALLOW, DENY      (the only order implemented; DENY, ALLOW is ignored
//                                      with a warning, as in p4p)
//   <regex> ALLOW [<asg> [<asl>]]     (no capture groups; asg DEFAULT, asl 0)
//   <regex> ALIAS <name> [<asg> [<asl>]]  (\1..\N in <name> are the regex's groups)
//   <regex> DENY [[FROM] <host> ...]  (no host: denied for everyone)
// Commands are case-insensitive. Patterns must match the whole PV name. A matching DENY
// always wins; otherwise the last matching ALLOW/ALIAS line in the file decides, and a name no
// line matches is denied. Regexes are PCRE2 here (Python's re in p4p); the common syntax is
// the same.

static std::vector<std::string> split_ws(const std::string& line) {
    std::istringstream iss(line);
    std::vector<std::string> out;
    std::string t;
    while (iss >> t) out.push_back(t);
    return out;
}

static std::string upper(std::string s) {
    for (auto& c : s) c = (char)toupper((unsigned char)c);
    return s;
}

static bool parse_int(const std::string& s, int& out) {
    if (s.empty()) return false;
    char* end = nullptr;
    long v = strtol(s.c_str(), &end, 10);
    if (*end) return false;
    out = (int)v;
    return true;
}

// pvlist ALIAS targets use \1-style group references; the routes use PCRE2 substitution
// syntax. Converts \N (not preceded by a backslash, as p4p) to ${N}, checking N against the
// pattern's group count, and escapes '$'.
static bool convert_alias_target(const std::string& in, int groups, std::string& out, std::string& err) {
    out.clear();
    for (size_t i = 0; i < in.size(); ++i) {
        char c = in[i];
        if (c == '$') { out += "$$"; continue; }
        if (c == '\\' && i + 1 < in.size() && isdigit((unsigned char)in[i + 1]) &&
            !(i > 0 && in[i - 1] == '\\')) {
            size_t j = i + 1;
            while (j < in.size() && isdigit((unsigned char)in[j])) ++j;
            int n = atoi(in.substr(i + 1, j - i - 1).c_str());
            if (n < 1 || n > groups) {
                err = "out of range substitution \\" + std::to_string(n) + " (pattern has " +
                      std::to_string(groups) + " groups)";
                return false;
            }
            out += "${" + std::to_string(n) + "}";
            i = j - 1;
            continue;
        }
        out += c;
    }
    return true;
}

// The variables the CA client library reads for a context (cac.cpp when it's created,
// udpiiu.cpp at its first channel), which a client's "EPICS_CA_*" keys can set.
static bool ca_client_variable(const std::string& name) {
    static const char* const known[] = {
        "EPICS_CA_ADDR_LIST", "EPICS_CA_AUTO_ADDR_LIST", "EPICS_CA_SERVER_PORT",
        "EPICS_CA_REPEATER_PORT", "EPICS_CA_CONN_TMO", "EPICS_CA_MAX_ARRAY_BYTES",
        "EPICS_CA_AUTO_ARRAY_BYTES", "EPICS_CA_MAX_SEARCH_PERIOD", "EPICS_CA_NAME_SERVERS",
        "EPICS_CA_MCAST_TTL"};
    for (const char* k : known)
        if (name == k) return true;
    return false;
}

// A server's "EPICS_CA*" key. rsrv is one CA server for all servers: the variables it reads per
// interface are the server's own settings (and override its keys of the same meaning); those
// it reads once, for all of them, go to spec.env, set when rsrv starts (gate_check_servers()
// makes sure all servers agree). The EPICS_CA_* variables rsrv only uses as defaults of
// EPICS_CAS_* ones are ignored with a hint: the gateway sets the CAS ones it uses from the keys.
static void server_variable(const std::string& name, const std::string& value, const std::string& where,
                            GateServerSpec& spec, std::vector<std::string>& errors) {
    if (name == "EPICS_CAS_INTF_ADDR_LIST") {
        spec.interfaces = split_ws(value);
    } else if (name == "EPICS_CAS_SERVER_PORT") {
        if (!parse_int(value, spec.port) || spec.port <= 0 || spec.port > 65535)
            errors.push_back(where + ": \"" + name + "\" must be a port number");
    } else if (name == "EPICS_CAS_BEACON_ADDR_LIST") {
        spec.addrlist = value;
    } else if (name == "EPICS_CAS_AUTO_BEACON_ADDR_LIST") {
        spec.autoaddrlist = upper(value) != "NO";
    } else if (name == "EPICS_CAS_IGNORE_ADDR_LIST") {
        spec.ignoreaddr = split_ws(value);
    } else if (name == "EPICS_CAS_BEACON_PERIOD" || name == "EPICS_CAS_BEACON_PORT" ||
               name == "EPICS_CA_MAX_ARRAY_BYTES" || name == "EPICS_CA_AUTO_ARRAY_BYTES" ||
               name == "EPICS_CA_MCAST_TTL") {
        spec.env[name] = value;
    } else {
        const char* hint = "";
        if (name == "EPICS_CA_ADDR_LIST" || name == "EPICS_CA_AUTO_ADDR_LIST")
            hint = " (beacons: \"addrlist\", \"autoaddrlist\")";
        else if (name == "EPICS_CA_SERVER_PORT") hint = " (\"serverport\")";
        else if (name == "EPICS_CA_BEACON_PERIOD") hint = " (EPICS_CAS_BEACON_PERIOD)";
        else if (name == "EPICS_CA_REPEATER_PORT") hint = " (EPICS_CAS_BEACON_PORT)";
        errlogPrintf("gateLoadConfig: %s: \"%s\" ignored: not a setting of the gateway's CA "
                     "server%s\n", where.c_str(), name.c_str(), hint);
    }
}

bool gate_parse_pvlist(const std::string& text, const std::string& source,
                       std::vector<GateRouteSpec>& routes, std::vector<std::string>& errors) {
    std::istringstream iss(text);
    std::string line;
    int lineno = 0;
    while (std::getline(iss, line)) {
        ++lineno;
        std::string where = source + ":" + std::to_string(lineno) + ": ";
        auto tok = split_ws(line);
        if (tok.empty() || tok[0][0] == '#') continue;

        if (tok[0] == "EVALUATION" && tok.size() >= 2 && tok[1] == "ORDER") {
            std::string order;
            for (size_t i = 2; i < tok.size(); ++i) order += tok[i];
            if (order == "DENY,ALLOW")
                errlogPrintf("%sIgnoring \"EVALUATION ORDER DENY, ALLOW\": only ALLOW, DENY is implemented\n",
                             where.c_str());
            else if (order != "ALLOW,DENY")
                errors.push_back(where + "invalid evaluation order '" + order + "'");
            continue;
        }
        if (tok.size() < 2) {
            errors.push_back(where + "missing command after pattern '" + tok[0] + "'");
            continue;
        }

        GateRouteSpec spec;
        spec.pattern = tok[0];
        std::string cmd = upper(tok[1]);
        std::vector<std::string> args(tok.begin() + 2, tok.end());
        std::string err;
        int groups = 0;
        pcre2_code* re = gate_compile_pattern(spec.pattern, &groups, err);
        if (!re) {
            errors.push_back(where + err);
            continue;
        }
        pcre2_code_free(re);

        size_t maxArgs = 0;
        if (cmd == "DENY") {
            spec.deny = true;
            if (!args.empty() && upper(args[0]) == "FROM") args.erase(args.begin());
            spec.hosts = args;
            maxArgs = args.size();
        } else if (cmd == "ALLOW" || cmd == "ALIAS") {
            size_t first = 0;
            if (cmd == "ALIAS") {
                if (args.empty()) {
                    errors.push_back(where + "ALIAS without a PV name");
                    continue;
                }
                if (!convert_alias_target(args[0], groups, spec.target, err)) {
                    errors.push_back(where + err);
                    continue;
                }
                first = 1;
            } else if (groups) {
                errors.push_back(where + "capture groups not permitted with ALLOW '" + spec.pattern +
                                 "'. Consider switching to ALIAS or a non-capture group.");
                continue;
            }
            if (args.size() > first) spec.asg = args[first];
            if (args.size() > first + 1 && !parse_int(args[first + 1], spec.asl)) {
                errors.push_back(where + "access security level '" + args[first + 1] + "' is not a number");
                continue;
            }
            maxArgs = first + 2;
        } else {
            errors.push_back(where + "unknown command '" + tok[1] + "'");
            continue;
        }
        if (args.size() > maxArgs)
            errlogPrintf("%swarning: ignoring extra words after '%s %s'\n", where.c_str(),
                         spec.pattern.c_str(), tok[1].c_str());
        routes.push_back(spec);
    }
    return errors.empty();
}

// --- JSON --------------------------------------------------------------------------------
//
// yajl only offers an event parser; the file is small, so it's built into a tree first.

namespace {

struct JVal {
    enum Type { Null, Bool, Int, Double, String, Array, Object } type = Null;
    bool b = false;
    long long i = 0;
    double d = 0;
    std::string s;
    std::vector<JVal> a;
    std::vector<std::pair<std::string, JVal>> o;
};

struct JBuilder {
    JVal root;
    std::vector<JVal*> stack; // open containers; their parents aren't modified while open
    std::string key;
    bool done = false;

    JVal* add(JVal&& v) {
        if (stack.empty()) {
            root = std::move(v);
            done = true;
            return &root;
        }
        JVal* parent = stack.back();
        if (parent->type == JVal::Array) {
            parent->a.push_back(std::move(v));
            return &parent->a.back();
        }
        parent->o.emplace_back(key, std::move(v));
        return &parent->o.back().second;
    }
};

int jb_null(void* ctx) { ((JBuilder*)ctx)->add(JVal()); return 1; }
int jb_bool(void* ctx, int v) { JVal j; j.type = JVal::Bool; j.b = v != 0; ((JBuilder*)ctx)->add(std::move(j)); return 1; }
int jb_int(void* ctx, gate_yajl_int_t v) { JVal j; j.type = JVal::Int; j.i = v; ((JBuilder*)ctx)->add(std::move(j)); return 1; }
int jb_double(void* ctx, double v) { JVal j; j.type = JVal::Double; j.d = v; ((JBuilder*)ctx)->add(std::move(j)); return 1; }
int jb_string(void* ctx, const unsigned char* s, gate_yajl_len_t len) {
    JVal j; j.type = JVal::String; j.s.assign((const char*)s, len);
    ((JBuilder*)ctx)->add(std::move(j));
    return 1;
}
int jb_start_map(void* ctx) {
    JBuilder* b = (JBuilder*)ctx;
    JVal j; j.type = JVal::Object;
    b->stack.push_back(b->add(std::move(j)));
    return 1;
}
int jb_key(void* ctx, const unsigned char* s, gate_yajl_len_t len) {
    ((JBuilder*)ctx)->key.assign((const char*)s, len);
    return 1;
}
int jb_start_array(void* ctx) {
    JBuilder* b = (JBuilder*)ctx;
    JVal j; j.type = JVal::Array;
    b->stack.push_back(b->add(std::move(j)));
    return 1;
}
int jb_end(void* ctx) { ((JBuilder*)ctx)->stack.pop_back(); return 1; }

const yajl_callbacks jbCallbacks = {
    jb_null, jb_bool, jb_int, jb_double, NULL /* yajl_number */, jb_string,
    jb_start_map, jb_key, jb_end, jb_start_array, jb_end
};

// p4p's configuration files may contain C-style comments.
yajl_handle alloc_parser(JBuilder* b) {
#if EPICS_VERSION_AT_LEAST(7,0,0,0)
    yajl_handle h = gate_yajl_alloc(&jbCallbacks, b);
    if (h) yajl_config(h, yajl_allow_comments, 1);
    return h;
#else
    yajl_parser_config cfg = { 1 /* allowComments */, 1 /* checkUTF8 */ };
    return yajl_alloc(&jbCallbacks, &cfg, NULL, b);
#endif
}

bool parse_json(const std::string& text, JVal& out, std::string& err) {
    JBuilder b;
    yajl_handle h = alloc_parser(&b);
    if (!h) { err = "out of memory"; return false; }
    yajl_status st = yajl_parse(h, (const unsigned char*)text.data(), text.size());
    if (st == yajl_status_ok) st = gate_yajl_complete_parse(h);
    if (st != yajl_status_ok) {
        unsigned char* msg = yajl_get_error(h, 1, (const unsigned char*)text.data(), text.size());
        err = msg ? (const char*)msg : "parse error";
        if (msg) yajl_free_error(h, msg);
        yajl_free(h);
        return false;
    }
    yajl_free(h);
    out = std::move(b.root);
    return true;
}

// Reads the members of one JSON object, recording type errors and unknown keys.
class ObjReader {
public:
    ObjReader(const JVal& v, const std::string& where, std::vector<std::string>& errors)
        : v(v), where(where), errors(errors) {
        if (v.type != JVal::Object) errors.push_back(where + ": not an object");
    }
    const JVal* get(const char* key) {
        used.insert(key);
        if (v.type != JVal::Object) return nullptr;
        for (const auto& kv : v.o)
            if (kv.first == key) return &kv.second;
        return nullptr;
    }
    bool has(const char* key) { return get(key) != nullptr; }
    void str(const char* key, std::string& out) {
        const JVal* j = get(key);
        if (!j) return;
        if (j->type == JVal::String) out = j->s;
        else errors.push_back(where + ": \"" + key + "\" must be a string");
    }
    void boolean(const char* key, bool& out) {
        const JVal* j = get(key);
        if (!j) return;
        if (j->type == JVal::Bool) out = j->b;
        else errors.push_back(where + ": \"" + key + "\" must be true or false");
    }
    void number(const char* key, double& out) {
        const JVal* j = get(key);
        if (!j) return;
        if (j->type == JVal::Int) out = (double)j->i;
        else if (j->type == JVal::Double) out = j->d;
        else errors.push_back(where + ": \"" + key + "\" must be a number");
    }
    void integer(const char* key, int& out) {
        const JVal* j = get(key);
        if (!j) return;
        if (j->type == JVal::Int) out = (int)j->i;
        else errors.push_back(where + ": \"" + key + "\" must be an integer");
    }
    // A string (split at whitespace and commas) or an array of strings.
    void strings(const char* key, std::vector<std::string>& out) {
        const JVal* j = get(key);
        if (!j) return;
        if (j->type == JVal::String) {
            std::string t = j->s;
            for (auto& c : t) if (c == ',') c = ' ';
            out = split_ws(t);
        } else if (j->type == JVal::Array) {
            out.clear();
            for (const auto& e : j->a) {
                if (e.type == JVal::String) out.push_back(e.s);
                else errors.push_back(where + ": \"" + key + "\" must contain strings");
            }
        } else {
            errors.push_back(where + ": \"" + key + "\" must be a string or a list of strings");
        }
    }
    // Keys starting with `prefix` (p4p's pass-through "EPICS_PVA*" keys, for CA), in file
    // order: a string, a number, true/false (YES/NO) or a list of strings (joined by spaces).
    std::vector<std::pair<std::string, std::string>> passthrough(const std::string& prefix) {
        std::vector<std::pair<std::string, std::string>> out;
        if (v.type != JVal::Object) return out;
        for (const auto& kv : v.o) {
            if (kv.first.compare(0, prefix.size(), prefix) != 0) continue;
            used.insert(kv.first);
            const JVal& j = kv.second;
            std::string value;
            if (j.type == JVal::String) value = j.s;
            else if (j.type == JVal::Int) value = std::to_string(j.i);
            else if (j.type == JVal::Double) {
                char buf[32];
                snprintf(buf, sizeof(buf), "%.17g", j.d);
                value = buf;
            } else if (j.type == JVal::Bool) value = j.b ? "YES" : "NO";
            else if (j.type == JVal::Array) {
                bool ok = true;
                for (const auto& e : j.a) {
                    if (e.type != JVal::String) ok = false;
                    else value += (value.empty() ? "" : " ") + e.s;
                }
                if (!ok) errors.push_back(where + ": \"" + kv.first + "\" must contain strings");
            } else {
                errors.push_back(where + ": \"" + kv.first + "\" must be a string, a number, "
                                 "true/false or a list of strings");
                continue;
            }
            out.emplace_back(kv.first, value);
        }
        return out;
    }
    // p4p keys this gateway accepts but doesn't implement.
    void unsupported(const char* key, const char* why) {
        if (get(key)) errlogPrintf("gateLoadConfig: %s: \"%s\" ignored (%s)\n", where.c_str(), key, why);
    }
    void warn_unknown() {
        if (v.type != JVal::Object) return;
        for (const auto& kv : v.o)
            if (!used.count(kv.first))
                errlogPrintf("gateLoadConfig: %s: unknown key \"%s\" ignored\n", where.c_str(), kv.first.c_str());
    }
private:
    const JVal& v;
    std::string where;
    std::vector<std::string>& errors;
    std::set<std::string> used;
};

struct ServerConfig {
    GateServerSpec spec;
    std::string statusprefix;
    std::string access;            // resolved path
    std::string pvlist;            // resolved path
    std::vector<GateRouteSpec> routes;
    bool hasRoutes = false;        // "pvlist" with content, or "pvs"
};

std::string resolve_path(const std::string& dir, const std::string& path) {
    if (path.empty() || path[0] == '/' || dir.empty()) return path;
    return dir + "/" + path;
}

void read_routes(const JVal& pvs, const std::string& where, std::vector<GateRouteSpec>& out,
                 std::vector<std::string>& errors) {
    if (pvs.type != JVal::Array) {
        errors.push_back(where + ": \"pvs\" must be a list");
        return;
    }
    for (size_t i = 0; i < pvs.a.size(); ++i) {
        std::string w = where + " pvs[" + std::to_string(i) + "]";
        ObjReader r(pvs.a[i], w, errors);
        GateRouteSpec spec;
        std::string action = "allow";
        r.str("pattern", spec.pattern);
        r.str("action", action);
        if (spec.pattern.empty()) errors.push_back(w + ": \"pattern\" missing");
        if (action == "deny") {
            spec.deny = true;
            r.strings("hosts", spec.hosts);
            for (const char* k : {"client", "as_group", "asl", "target"})
                if (r.has(k)) errors.push_back(w + ": \"" + k + "\" is not valid with \"action\":\"deny\"");
        } else if (action == "allow") {
            r.str("client", spec.client);
            r.str("as_group", spec.asg);
            r.integer("asl", spec.asl);
            r.str("target", spec.target);
            if (r.has("hosts")) errors.push_back(w + ": \"hosts\" is only valid with \"action\":\"deny\"");
        } else {
            errors.push_back(w + ": \"action\" must be \"allow\" or \"deny\"");
        }
        r.warn_unknown();
        std::string err;
        if (!spec.pattern.empty()) {
            pcre2_code* re = gate_compile_pattern(spec.pattern, NULL, err);
            if (re) pcre2_code_free(re);
            if (!re || !gate_check_target(spec.pattern, spec.target, err)) errors.push_back(w + ": " + err);
        }
        out.push_back(spec);
    }
}

} // namespace

void gate_load_config(const char* filename) {
    std::string file = filename ? filename : "";
    std::string text, err;
    if (!gate_read_file(file, text)) {
        errlogPrintf("gateLoadConfig: could not open '%s'\n", file.c_str());
        return;
    }
    JVal root;
    if (!parse_json(text, root, err)) {
        errlogPrintf("gateLoadConfig: failed to parse '%s': %s\n", file.c_str(), err.c_str());
        return;
    }
    size_t slash = file.rfind('/');
    std::string dir = slash == std::string::npos ? "" : file.substr(0, slash);

    std::vector<std::string> errors;
    ObjReader top(root, file, errors);
    if (const JVal* v = top.get("version")) {
        if (v->type != JVal::Int || (v->i != 1 && v->i != 2))
            errlogPrintf("gateLoadConfig: %s: unsupported \"version\", reading it as version 2\n", file.c_str());
    }
    bool readOnly = false;
    top.boolean("readOnly", readOnly);
    top.unsupported("statsdb", "p4p's statistics database has no equivalent here");

    std::vector<GateClientSpec> clientSpecs;
    std::set<std::string> clientNames;
    if (const JVal* cl = top.get("clients")) {
        if (cl->type != JVal::Array) errors.push_back(file + ": \"clients\" must be a list");
        else for (size_t i = 0; i < cl->a.size(); ++i) {
            std::string w = file + " clients[" + std::to_string(i) + "]";
            ObjReader r(cl->a[i], w, errors);
            GateClientSpec spec;
            r.str("name", spec.name);
            std::vector<std::string> addrs;
            r.strings("addrlist", addrs);
            for (const auto& a : addrs) spec.addrlist += (spec.addrlist.empty() ? "" : " ") + a;
            r.boolean("autoaddrlist", spec.autoaddrlist);
            r.integer("serverport", spec.port);
            std::string provider = "ca";
            r.str("provider", provider);
            if (provider != "ca") errors.push_back(w + ": \"provider\" must be \"ca\"");
            r.unsupported("bcastport", "Channel Access searches go to \"serverport\"");
            // As p4p's "EPICS_PVA_*": the client's own CA settings, overriding the keys above.
            for (const auto& kv : r.passthrough("EPICS_CA_")) {
                if (ca_client_variable(kv.first)) spec.env[kv.first] = kv.second;
                else errlogPrintf("gateLoadConfig: %s: \"%s\" ignored: the CA client library "
                                  "doesn't read it\n", w.c_str(), kv.first.c_str());
            }
            r.warn_unknown();
            w = file + " client '" + spec.name + "'";
            if (spec.name.empty()) errors.push_back(file + " clients[" + std::to_string(i) + "]: \"name\" missing");
            else if (!clientNames.insert(spec.name).second) errors.push_back(w + ": defined twice");
            else if (gate_client_defined(spec.name)) errors.push_back(w + ": already exists");
            clientSpecs.push_back(spec);
        }
    }
    auto clientKnown = [&](const std::string& c) { return clientNames.count(c) || gate_client_defined(c); };

    std::vector<ServerConfig> serverConfigs;
    std::set<std::string> serverNames;
    std::string access;
    if (const JVal* sv = top.get("servers")) {
        if (sv->type != JVal::Array) errors.push_back(file + ": \"servers\" must be a list");
        else for (size_t i = 0; i < sv->a.size(); ++i) {
            std::string w = file + " servers[" + std::to_string(i) + "]";
            ObjReader r(sv->a[i], w, errors);
            ServerConfig sc;
            r.str("name", sc.spec.name);
            if (!sc.spec.name.empty()) w = file + " server '" + sc.spec.name + "'";
            r.strings("clients", sc.spec.clients);
            r.strings("interface", sc.spec.interfaces);
            std::vector<std::string> addrs;
            r.strings("addrlist", addrs);
            for (const auto& a : addrs) sc.spec.addrlist += (sc.spec.addrlist.empty() ? "" : " ") + a;
            r.boolean("autoaddrlist", sc.spec.autoaddrlist);
            r.strings("ignoreaddr", sc.spec.ignoreaddr);
            r.integer("serverport", sc.spec.port);
            r.str("statusprefix", sc.statusprefix);
            r.str("access", sc.access);
            r.str("pvlist", sc.pvlist);
            r.unsupported("bcastport", "Channel Access servers receive searches on \"serverport\"");
            r.boolean("getcache", sc.spec.getcache);
            r.number("getholdoff", sc.spec.getholdoff);
            if (sc.spec.getholdoff < 0) errors.push_back(w + ": \"getholdoff\" can't be negative");
            r.unsupported("acf_client", "ACF INP links are not supported");
            // As p4p's "EPICS_PVA*": the server's CA server settings, overriding the keys above.
            for (const auto& kv : r.passthrough("EPICS_CA"))
                server_variable(kv.first, kv.second, w, sc.spec, errors);
            if (sc.spec.name.empty()) errors.push_back(w + ": \"name\" missing");
            else if (!serverNames.insert(sc.spec.name).second) errors.push_back(w + ": defined twice");
            else if (gate_server_defined(sc.spec.name)) errors.push_back(w + ": already exists");
            for (const auto& c : sc.spec.clients)
                if (!clientKnown(c)) errors.push_back(w + ": unknown client '" + c + "'");

            if (!sc.access.empty()) {
                sc.access = resolve_path(dir, sc.access);
                std::string acf;
                if (!gate_read_file(sc.access, acf))
                    errors.push_back(w + ": can't read access security file '" + sc.access + "'");
                // asLib is process-wide: one ACF for the whole gateway.
                if (access.empty()) access = sc.access;
                else if (access != sc.access)
                    errors.push_back(w + ": \"access\" differs from another server's; "
                                     "all servers share one access security file");
            }
            if (!sc.pvlist.empty()) {
                sc.pvlist = resolve_path(dir, sc.pvlist);
                std::string pvtext;
                if (!gate_read_file(sc.pvlist, pvtext)) {
                    errors.push_back(w + ": can't read pvlist '" + sc.pvlist + "'");
                } else if (!pvtext.empty()) {
                    // As in p4p, an empty pvlist file is like none: the default ".* ALLOW".
                    gate_parse_pvlist(pvtext, sc.pvlist, sc.routes, errors);
                    sc.hasRoutes = true;
                }
            }
            if (const JVal* pvs = r.get("pvs")) {
                read_routes(*pvs, w, sc.routes, errors);
                sc.hasRoutes = true;
            }
            for (const auto& rt : sc.routes) {
                if (!rt.deny && !rt.client.empty() && !clientKnown(rt.client))
                    errors.push_back(w + ": route '" + rt.pattern + "' uses unknown client '" + rt.client + "'");
                for (const auto& h : rt.hosts) {
                    struct sockaddr_in sa;
                    if (aToIPAddr(h.c_str(), 0, &sa) != 0)
                        errors.push_back(w + ": route '" + rt.pattern + "': can't resolve host '" + h + "'");
                }
            }
            r.warn_unknown();
            serverConfigs.push_back(std::move(sc));
        }
    }
    top.warn_unknown();
    if (!serverConfigs.empty() && gate_is_started()) {
        errors.push_back(file + ": servers can't be added after gateStart");
    } else if (errors.empty()) {
        std::vector<GateServerSpec> specs;
        for (const auto& sc : serverConfigs) specs.push_back(sc.spec);
        gate_check_servers(specs, errors);
    }

    if (!errors.empty()) {
        for (const auto& e : errors) errlogPrintf("gateLoadConfig: %s\n", e.c_str());
        errlogPrintf("gateLoadConfig: '%s' not loaded (%zu errors)\n", file.c_str(), errors.size());
        return;
    }

    // Access security first, so asLib is active before any server's statistics PVs (or later
    // channels) register their ASG membership -- and as the last check: asLib has no dry run,
    // but asInitFile() keeps the previous state when the file doesn't parse. A gateway whose
    // access security file didn't load must not start serving with everything allowed, so
    // then nothing at all is applied.
    if (!access.empty() && !gate_load_access_file(access, err)) {
        errlogPrintf("gateLoadConfig: %s\n", err.c_str());
        errlogPrintf("gateLoadConfig: '%s' not loaded (access security file)\n", file.c_str());
        return;
    }
    bool ok = true;
    auto fail = [&](const std::string& e) { errlogPrintf("gateLoadConfig: %s\n", e.c_str()); ok = false; };
    if (readOnly) gate_set_read_only(true);
    for (const auto& spec : clientSpecs)
        if (!gate_create_client(spec, err)) fail(err);
    for (auto& sc : serverConfigs) {
        if (!gate_create_server(sc.spec, err)) { fail(err); continue; }
        if (sc.hasRoutes && !gate_add_routes(sc.spec.name, sc.routes, err)) fail(err);
        if (!sc.statusprefix.empty() && !gate_init_stats(sc.spec.name, sc.statusprefix, "", err)) fail(err);
    }
    if (ok) errlogPrintf("gateLoadConfig: '%s' loaded\n", file.c_str());
    else errlogPrintf("gateLoadConfig: '%s' only partially loaded\n", file.c_str());
}
