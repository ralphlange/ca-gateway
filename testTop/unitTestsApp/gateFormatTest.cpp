// Unit test of GateFormat.cpp: the DBR_* responses the gateway builds from its cache (for
// monitors, and for reads of a server with "getcache"), checked for every native type the
// cache can hold against every request type 0..34 (plain, STS, TIME, GR, CTRL), and the
// extraction of time and properties from upstream DBR_TIME_*/DBR_CTRL_* buffers.
//
// The expected values come from plain C++ conversions of exactly representable test values,
// and cvtDoubleToString() for strings with a precision: independent of the code under test.

#include "gate_compat.h"
#include "GateFormat.h"

#include <cmath>
#include <cstring>
#include <string>
#include <vector>

#include <cvtFast.h>
#include <epicsStdio.h>
#include <epicsUnitTest.h>
#include <testMain.h>

// As in the gateway (gateShim.c): no record support behind a value, so Base's converters
// that ask for one (getFloatString() & co., for the precision) get none.
extern "C" rset* dbGetRset(const struct dbAddr*) { return NULL; }

namespace {

const short STATUS = 4;   // HIGH
const short SEVERITY = 1; // MINOR
const epicsTimeStamp STAMP = {123456789u, 987654321u};
const long N = 3;

GateStaticMeta testMeta() {
    GateStaticMeta m;
    m.valid = true;
    m.precision = 2;
    strcpy(m.units, "mm");
    m.upper_disp_limit = 100;
    m.lower_disp_limit = 1;
    m.upper_alarm_limit = 90;
    m.upper_warning_limit = 80;
    m.lower_warning_limit = 20;
    m.lower_alarm_limit = 10;
    m.upper_ctrl_limit = 95;
    m.lower_ctrl_limit = 5;
    m.no_str = 3;
    strcpy(m.strs[0], "Zero");
    strcpy(m.strs[1], "One");
    strcpy(m.strs[2], "Two");
    return m;
}

// A source of N values of one native type, and the same values as doubles (exact in every
// target type below: non-negative, at most 255, fractions only for float/double).
struct Source {
    const char* name;
    int dbf; // G_S_DBF_*
    std::vector<char> raw;
    std::vector<double> values;
    std::vector<std::string> strings; // the values as an IOC gives them as strings
};

template <typename T>
Source numericSource(const char* name, int dbf, const double (&v)[N], bool integer) {
    Source s;
    s.name = name;
    s.dbf = dbf;
    for (double x : v) {
        T t = (T)x;
        const char* p = (const char*)&t;
        s.raw.insert(s.raw.end(), p, p + sizeof(T));
        s.values.push_back(x);
        char buf[MAX_STRING_SIZE];
        if (integer) epicsSnprintf(buf, sizeof(buf), "%d", (int)x);
        else cvtDoubleToString(x, buf, 2); // the cached precision
        s.strings.push_back(buf);
    }
    return s;
}

std::vector<Source> sources() {
    const double ints[N] = {0, 42, 200};
    const double reals[N] = {1.25, 42, 200.5};
    std::vector<Source> all;
    all.push_back(numericSource<epicsInt16>("short", G_S_DBF_SHORT, ints, true));
    all.push_back(numericSource<epicsUInt8>("char", G_S_DBF_CHAR, ints, true)); // unsigned in CA
    all.push_back(numericSource<epicsInt32>("long", G_S_DBF_LONG, ints, true));
    all.push_back(numericSource<epicsFloat32>("float", G_S_DBF_FLOAT, reals, false));
    all.push_back(numericSource<epicsFloat64>("double", G_S_DBF_DOUBLE, reals, false));
    const double states[N] = {0, 2, 1};
    Source e = numericSource<epicsEnum16>("enum", G_S_DBF_ENUM, states, true);
    e.strings = {"Zero", "Two", "One"}; // as strings: the state strings
    all.push_back(e);
    Source s;
    s.name = "string";
    s.dbf = G_S_DBF_STRING;
    for (const char* v : {"0", "42", "200"}) {
        char buf[MAX_STRING_SIZE] = {};
        strcpy(buf, v);
        s.raw.insert(s.raw.end(), buf, buf + MAX_STRING_SIZE);
        s.values.push_back(atof(v));
        s.strings.push_back(v);
    }
    all.push_back(s);
    return all;
}

const char* basicName(int basic) {
    static const char* names[] = {"STRING", "SHORT", "FLOAT", "ENUM", "CHAR", "LONG", "DOUBLE"};
    return names[basic];
}
const char* categoryName(int category) {
    static const char* names[] = {"", "STS_", "TIME_", "GR_", "CTRL_"};
    return names[category];
}

// The i-th value of a response of basic type `basic`, as a double (numeric types) and as text.
double valueAt(int basic, const void* value, long i) {
    switch (basic) {
        case 1: return ((const dbr_short_t*)value)[i];
        case 2: return ((const dbr_float_t*)value)[i];
        case 3: return ((const dbr_enum_t*)value)[i];
        case 4: return ((const dbr_char_t*)value)[i];
        case 5: return ((const dbr_long_t*)value)[i];
        case 6: return ((const dbr_double_t*)value)[i];
        default: return NAN;
    }
}

// What the expected value is when converted to `basic`: integer types truncate.
double expectedNumber(int basic, double x) {
    return (basic == 2 || basic == 6) ? x : std::trunc(x);
}

template <typename T>
bool numericMetaOk(const T* p, const GateStaticMeta& m) {
    typedef decltype(p->upper_disp_limit) L;
    return strcmp(p->units, m.units) == 0 && p->upper_disp_limit == (L)m.upper_disp_limit &&
           p->lower_disp_limit == (L)m.lower_disp_limit && p->upper_alarm_limit == (L)m.upper_alarm_limit &&
           p->upper_warning_limit == (L)m.upper_warning_limit &&
           p->lower_warning_limit == (L)m.lower_warning_limit && p->lower_alarm_limit == (L)m.lower_alarm_limit;
}
template <typename T>
bool ctrlLimitsOk(const T* p, const GateStaticMeta& m) {
    typedef decltype(p->upper_ctrl_limit) L;
    return p->upper_ctrl_limit == (L)m.upper_ctrl_limit && p->lower_ctrl_limit == (L)m.lower_ctrl_limit;
}
template <typename T>
bool enumMetaOk(const T* p, const GateStaticMeta& m) {
    return p->no_str == m.no_str && memcmp(p->strs, m.strs, sizeof(p->strs)) == 0;
}

// The header fields of a response of `type`; all of type dbr_sts_* first, as in db_access.h.
bool headerOk(int type, const void* buf, const GateStaticMeta& m) {
    int basic = type % 7, category = type / 7;
    if (category == 0) return true;
    const dbr_sts_short* sts = (const dbr_sts_short*)buf; // status/severity lead every header
    if (sts->status != STATUS || sts->severity != SEVERITY) return false;
    if (category == 2) {
        const dbr_time_short* t = (const dbr_time_short*)buf;
        return t->stamp.secPastEpoch == STAMP.secPastEpoch && t->stamp.nsec == STAMP.nsec;
    }
    if (category == 1 || basic == 0) return true; // GR_/CTRL_STRING: as STS_STRING
    if (category == 3) {
        switch (basic) {
            case 1: return numericMetaOk((const dbr_gr_short*)buf, m);
            case 2: return numericMetaOk((const dbr_gr_float*)buf, m) && ((const dbr_gr_float*)buf)->precision == m.precision;
            case 3: return enumMetaOk((const dbr_gr_enum*)buf, m);
            case 4: return numericMetaOk((const dbr_gr_char*)buf, m);
            case 5: return numericMetaOk((const dbr_gr_long*)buf, m);
            case 6: return numericMetaOk((const dbr_gr_double*)buf, m) && ((const dbr_gr_double*)buf)->precision == m.precision;
        }
    }
    switch (basic) {
        case 1: return numericMetaOk((const dbr_ctrl_short*)buf, m) && ctrlLimitsOk((const dbr_ctrl_short*)buf, m);
        case 2: return numericMetaOk((const dbr_ctrl_float*)buf, m) && ctrlLimitsOk((const dbr_ctrl_float*)buf, m) &&
                       ((const dbr_ctrl_float*)buf)->precision == m.precision;
        case 3: return enumMetaOk((const dbr_ctrl_enum*)buf, m);
        case 4: return numericMetaOk((const dbr_ctrl_char*)buf, m) && ctrlLimitsOk((const dbr_ctrl_char*)buf, m);
        case 5: return numericMetaOk((const dbr_ctrl_long*)buf, m) && ctrlLimitsOk((const dbr_ctrl_long*)buf, m);
        case 6: return numericMetaOk((const dbr_ctrl_double*)buf, m) && ctrlLimitsOk((const dbr_ctrl_double*)buf, m) &&
                       ((const dbr_ctrl_double*)buf)->precision == m.precision;
    }
    return false;
}

void testAllTypes() {
    testDiag("--- every native type x every request type 0..34 ---");
    GateStaticMeta meta = testMeta();
    for (const Source& src : sources()) {
        for (int type = 0; type <= DBR_CTRL_DOUBLE; ++type) {
            int basic = type % 7;
            std::vector<char> buf(dbr_size_n(type, N) + 64, '\x55');
            long n = N;
            int rc = gate_format_response(src.dbf, type, buf.data(), &n, N, STATUS, SEVERITY, STAMP,
                                          src.raw.data(), meta);
            const char* value = buf.data() + dbr_size[type] - dbr_value_size[type];
            bool valuesOk = rc == 0 && n == N;
            std::string got;
            for (long i = 0; valuesOk && i < N; ++i) {
                if (basic == 0) {
                    std::string s(value + i * MAX_STRING_SIZE);
                    valuesOk = s == src.strings[i];
                    got += "'" + s + "' ";
                } else if (src.dbf == G_S_DBF_STRING || basic != 3 || src.dbf == G_S_DBF_ENUM) {
                    double v = valueAt(basic, value, i);
                    valuesOk = v == expectedNumber(basic, src.values[i]);
                    char b[32];
                    epicsSnprintf(b, sizeof(b), "%g ", v);
                    got += b;
                } else {
                    // A number requested as DBR_ENUM: the value, truncated.
                    valuesOk = valueAt(basic, value, i) == std::trunc(src.values[i]);
                }
            }
            testOk(valuesOk && headerOk(type, buf.data(), meta), "%s as DBR_%s%s: rc %d, n %ld, %s",
                   src.name, categoryName(type / 7), basicName(basic), rc, n, got.c_str());
        }
    }
}

void testCounts() {
    testDiag("--- element counts ---");
    Source src = sources()[0]; // short
    GateStaticMeta meta = testMeta();
    std::vector<char> buf(dbr_size_n(DBR_TIME_LONG, N));
    long n = 2;
    int rc = gate_format_response(src.dbf, DBR_TIME_LONG, buf.data(), &n, N, STATUS, SEVERITY, STAMP,
                                  src.raw.data(), meta);
    testOk(rc == 0 && n == 2, "a request for 2 of 3 elements gets 2 (got %ld)", n);
    n = 0;
    rc = gate_format_response(src.dbf, DBR_TIME_LONG, buf.data(), &n, N, STATUS, SEVERITY, STAMP,
                              src.raw.data(), meta);
    testOk(rc == 0 && n == N, "a request for 0 elements (any number) gets all 3 (got %ld)", n);
    n = 5;
    rc = gate_format_response(src.dbf, DBR_TIME_LONG, buf.data(), &n, N, STATUS, SEVERITY, STAMP,
                              src.raw.data(), meta);
    testOk(rc == 0 && n == N, "a request for 5 elements gets the 3 there are (got %ld)", n);
}

void testUnsupported() {
    testDiag("--- requests GateFormat doesn't serve ---");
    Source src = sources()[0];
    GateStaticMeta meta = testMeta();
    std::vector<char> buf(256);
    for (int type : {DBR_PUT_ACKT, DBR_PUT_ACKS, DBR_STSACK_STRING, DBR_CLASS_NAME, -1}) {
        long n = 1;
        int rc = gate_format_response(src.dbf, type, buf.data(), &n, 1, STATUS, SEVERITY, STAMP,
                                      src.raw.data(), meta);
        testOk(rc == -1, "request type %d is refused", type);
    }
    long n = 1;
    testOk(gate_format_response(99, DBR_DOUBLE, buf.data(), &n, 1, STATUS, SEVERITY, STAMP,
                                src.raw.data(), meta) == -1,
           "an unknown native type is refused");
}

std::string asString(int dbf, const void* raw, const GateStaticMeta& meta) {
    char buf[MAX_STRING_SIZE * 2] = {};
    long n = 1;
    gate_format_response(dbf, DBR_STRING, buf, &n, 1, STATUS, SEVERITY, STAMP, raw, meta);
    return buf;
}

void testStrings() {
    testDiag("--- values as strings ---");
    GateStaticMeta meta = testMeta();
    epicsEnum16 e = 7; // below the largest possible state, but without a string
    testOk(asString(G_S_DBF_ENUM, &e, meta) == "", "an enum state without string: empty");
    e = 16;
    testOk(asString(G_S_DBF_ENUM, &e, meta) == "Illegal Value", "an enum beyond 15: Illegal Value");
    GateStaticMeta none;
    e = 2;
    testOk(asString(G_S_DBF_ENUM, &e, none) == "2", "an enum without cached strings: its number");
    epicsFloat64 d = 3.14159;
    meta.precision = 4;
    testOk(asString(G_S_DBF_DOUBLE, &d, meta) == "3.1416", "a double with PREC 4: '%s'",
           asString(G_S_DBF_DOUBLE, &d, meta).c_str());
    epicsFloat32 f = 2.5f;
    meta.precision = 0;
    testOk(asString(G_S_DBF_FLOAT, &f, meta) == "3" || asString(G_S_DBF_FLOAT, &f, meta) == "2",
           "a float with PREC 0: '%s'", asString(G_S_DBF_FLOAT, &f, meta).c_str());
    std::string s = asString(G_S_DBF_DOUBLE, &d, none);
    testOk(!s.empty() && atof(s.c_str()) > 3.14 && atof(s.c_str()) < 3.15,
           "a double without cached precision: Base's converter ('%s')", s.c_str());
    epicsUInt8 c = 250;
    testOk(asString(G_S_DBF_CHAR, &c, meta) == "250", "an unsigned char 250 stays positive");
}

void testExtract() {
    testDiag("--- extracting time and properties from upstream buffers ---");
    dbr_time_double t;
    memset(&t, 0, sizeof(t));
    t.status = 3;
    t.severity = 2;
    t.stamp.secPastEpoch = 11;
    t.stamp.nsec = 22;
    short status, severity;
    epicsTimeStamp stamp;
    gate_format_extract_time(G_S_DBF_DOUBLE, &t, &status, &severity, &stamp);
    testOk(status == 3 && severity == 2 && stamp.secPastEpoch == 11 && stamp.nsec == 22,
           "DBR_TIME_DOUBLE: status, severity, time stamp");
    const int dbfs[] = {G_S_DBF_STRING, G_S_DBF_SHORT, G_S_DBF_FLOAT, G_S_DBF_ENUM, G_S_DBF_CHAR, G_S_DBF_LONG};
    for (int dbf : dbfs) {
        dbr_time_long tl; // status/severity/stamp at the same place in every dbr_time_*
        memset(&tl, 0, sizeof(tl));
        tl.status = 5;
        tl.severity = 1;
        tl.stamp.secPastEpoch = 33;
        gate_format_extract_time(dbf, &tl, &status, &severity, &stamp);
        testOk(status == 5 && severity == 1 && stamp.secPastEpoch == 33, "DBR_TIME of native type %d", dbf);
    }

    dbr_ctrl_double cd;
    memset(&cd, 0, sizeof(cd));
    cd.precision = 3;
    strcpy(cd.units, "V");
    cd.upper_disp_limit = 10;
    cd.lower_ctrl_limit = -2;
    GateStaticMeta m;
    gate_format_extract_meta(G_S_DBF_DOUBLE, &cd, &m);
    testOk(m.valid && m.precision == 3 && strcmp(m.units, "V") == 0 && m.upper_disp_limit == 10 &&
           m.lower_ctrl_limit == -2, "DBR_CTRL_DOUBLE: precision, units, limits");
    dbr_ctrl_float cf;
    memset(&cf, 0, sizeof(cf));
    cf.precision = 1;
    cf.upper_alarm_limit = 7;
    m = GateStaticMeta();
    gate_format_extract_meta(G_S_DBF_FLOAT, &cf, &m);
    testOk(m.valid && m.precision == 1 && m.upper_alarm_limit == 7, "DBR_CTRL_FLOAT");
    dbr_ctrl_short cs;
    memset(&cs, 0, sizeof(cs));
    strcpy(cs.units, "A");
    cs.upper_ctrl_limit = 99;
    m = GateStaticMeta();
    gate_format_extract_meta(G_S_DBF_SHORT, &cs, &m);
    testOk(m.valid && m.precision == 0 && strcmp(m.units, "A") == 0 && m.upper_ctrl_limit == 99, "DBR_CTRL_SHORT");
    dbr_ctrl_long clg;
    memset(&clg, 0, sizeof(clg));
    clg.lower_warning_limit = -4;
    m = GateStaticMeta();
    gate_format_extract_meta(G_S_DBF_LONG, &clg, &m);
    testOk(m.valid && m.lower_warning_limit == -4, "DBR_CTRL_LONG");
    dbr_ctrl_char cc;
    memset(&cc, 0, sizeof(cc));
    cc.upper_disp_limit = 200;
    m = GateStaticMeta();
    gate_format_extract_meta(G_S_DBF_CHAR, &cc, &m);
    testOk(m.valid && m.upper_disp_limit == 200, "DBR_CTRL_CHAR (unsigned)");
    dbr_ctrl_enum ce;
    memset(&ce, 0, sizeof(ce));
    ce.no_str = 2;
    strcpy(ce.strs[1], "On");
    m = GateStaticMeta();
    gate_format_extract_meta(G_S_DBF_ENUM, &ce, &m);
    testOk(m.valid && m.no_str == 2 && strcmp(m.strs[1], "On") == 0, "DBR_CTRL_ENUM: state strings");
    m = GateStaticMeta();
    gate_format_extract_meta(G_S_DBF_STRING, &ce, &m);
    testOk(m.valid, "DBR_CTRL_STRING: nothing to extract, but valid");
}

} // namespace

MAIN(gateFormatTest)
{
    testPlan(7 * 35 + 3 + 6 + 7 + 14);

    testAllTypes();
    testCounts();
    testUnsupported();
    testStrings();
    testExtract();

    return testDone();
}
