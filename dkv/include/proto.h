// proto.h - the wire protocol.
//
// One line of ASCII header, then an optional raw payload:
//
//     <VERB> <a1> <a2> <a3> <payload_len>\n[payload bytes]
//
// Deliberately text-framed with an explicit length.  Text so you can debug the
// cluster with netcat; explicit length so values may contain spaces, newlines
// or binary.  This is the same shape Redis/Memcached use and for the same
// reason.
#pragma once
#include <string>
#include <vector>
#include <sstream>
#include <cstdint>

namespace dkv {

struct Msg {
    std::string verb;
    std::string a1, a2, a3;
    std::string payload;

    std::string encode() const {
        std::string h = verb + " " +
                        (a1.empty() ? "-" : a1) + " " +
                        (a2.empty() ? "-" : a2) + " " +
                        (a3.empty() ? "-" : a3) + " " +
                        std::to_string(payload.size()) + "\n";
        h += payload;
        return h;
    }

    // Parse a header line (without the trailing '\n').  Returns payload length
    // in `plen`, or false on a malformed header.
    static bool parseHeader(const std::string& line, Msg& m, size_t& plen) {
        std::istringstream is(line);
        std::string len;
        if (!(is >> m.verb >> m.a1 >> m.a2 >> m.a3 >> len)) return false;
        auto dash = [](std::string& s) { if (s == "-") s.clear(); };
        dash(m.a1); dash(m.a2); dash(m.a3);
        try { plen = static_cast<size_t>(std::stoull(len)); }
        catch (...) { return false; }
        return true;
    }
};

// ---- verbs ---------------------------------------------------------------
// client -> coordinator
//   GET   <key>                              -> OK <payload> | ERR notfound
//   PUT   <key>              [payload=value] -> OK | ERR
//   DEL   <key>                              -> OK | ERR
//   STAT                                     -> OK <json-ish payload>
//   JOIN  <id> <host> <port>                 -> OK      (admin: add a node)
//   LEAVE <id>                               -> OK      (admin: retire a node)
//
// coordinator -> node   (two-phase commit)
//   PREPARE <txid> <op> <key>  [payload]     -> VOTE_YES | VOTE_NO <reason>
//   COMMIT  <txid>                           -> OK
//   ABORT   <txid>                           -> OK
//   NGET    <key>                            -> OK <payload> | ERR notfound
//   PING                                     -> PONG
//   NSTAT                                    -> OK <payload>
//   RANGE   <lo> <hi>                        -> OK <payload: k\0v\0 stream>
//   INGEST  <key>            [payload=value] -> OK
// --------------------------------------------------------------------------

} // namespace dkv
