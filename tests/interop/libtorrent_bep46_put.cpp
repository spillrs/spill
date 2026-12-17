// Helper for tests/interop/libtorrent_bep46.py: publishes dictionary-valued
// BEP 46 mutable items using libtorrent-rasterbar's native C++ dht_put_item API
// (the upstream Python wrapper dht_put_mutable_item only accepts string-valued v).
#include <libtorrent/alert_types.hpp>
#include <libtorrent/bencode.hpp>
#include <libtorrent/entry.hpp>
#include <libtorrent/kademlia/ed25519.hpp>
#include <libtorrent/kademlia/item.hpp>
#include <libtorrent/session.hpp>
#include <libtorrent/session_params.hpp>
#include <libtorrent/settings_pack.hpp>
#include <libtorrent/sha1_hash.hpp>

#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <iterator>
#include <string>
#include <vector>

namespace {

std::vector<char> decode_hex(std::string const& s) {
    if (s.size() % 2 != 0) {
        std::cerr << "odd hex length\n";
        std::exit(2);
    }
    auto nibble = [](char c) -> int {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        std::cerr << "invalid hex char\n";
        std::exit(2);
    };
    std::vector<char> out;
    out.reserve(s.size() / 2);
    for (std::size_t i = 0; i < s.size(); i += 2) {
        out.push_back(static_cast<char>((nibble(s[i]) << 4) | nibble(s[i + 1])));
    }
    return out;
}

std::string encode_hex(char const* data, std::size_t len) {
    static char const digits[] = "0123456789abcdef";
    std::string out;
    out.reserve(len * 2);
    for (std::size_t i = 0; i < len; ++i) {
        auto b = static_cast<unsigned char>(data[i]);
        out.push_back(digits[b >> 4]);
        out.push_back(digits[b & 0x0f]);
    }
    return out;
}

} // namespace

int main(int argc, char** argv) {
    if (argc != 9) {
        std::cerr << "usage: " << argv[0]
                  << " HOST TARGET_HOST TARGET_PORT SEED_HEX SALT_HEX SEQ IH_HEX NAME\n";
        return 2;
    }
    std::string const host = argv[1];
    std::string const target_host = argv[2];
    int const target_port = std::atoi(argv[3]);
    auto const seed_vec = decode_hex(argv[4]);
    auto const salt_vec = decode_hex(argv[5]);
    std::int64_t const desired_seq = std::stoll(argv[6]);
    auto const ih_vec = decode_hex(argv[7]);
    std::string const name = argv[8];

    if (seed_vec.size() != 32 || ih_vec.size() != 20) {
        std::cerr << "expected 32-byte seed and 20-byte info hash\n";
        return 2;
    }

    std::array<char, 32> seed{};
    std::memcpy(seed.data(), seed_vec.data(), 32);
    auto const [pk, sk] = lt::dht::ed25519_create_keypair(seed);
    std::string const salt(salt_vec.begin(), salt_vec.end());
    std::string const ih(ih_vec.begin(), ih_vec.end());

    lt::settings_pack pack;
    pack.set_str(lt::settings_pack::listen_interfaces, host + ":0");
    pack.set_bool(lt::settings_pack::enable_dht, true);
    pack.set_bool(lt::settings_pack::enable_lsd, false);
    pack.set_bool(lt::settings_pack::enable_upnp, false);
    pack.set_bool(lt::settings_pack::enable_natpmp, false);
    pack.set_str(lt::settings_pack::dht_bootstrap_nodes, "");
    pack.set_bool(lt::settings_pack::dht_ignore_dark_internet, false);
    pack.set_bool(lt::settings_pack::dht_restrict_routing_ips, false);
    pack.set_bool(lt::settings_pack::dht_restrict_search_ips, false);
    pack.set_int(lt::settings_pack::dht_block_ratelimit, 1000);
    pack.set_int(lt::settings_pack::alert_mask,
                 lt::alert_category::dht | lt::alert_category::stats | lt::alert_category::error);
    lt::session ses(pack);
    ses.add_dht_node({target_host, target_port});

    // Wait for add_dht_node to populate the routing table before starting dht_put_item.
    auto const ready_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    bool have_node = false;
    while (!have_node && std::chrono::steady_clock::now() < ready_deadline) {
        ses.post_dht_stats();
        ses.wait_for_alert(std::chrono::milliseconds(100));
        std::vector<lt::alert*> alerts;
        ses.pop_alerts(&alerts);
        for (lt::alert* a : alerts) {
            if (auto* stats = lt::alert_cast<lt::dht_stats_alert>(a)) {
                for (auto const& bucket : stats->routing_table) {
                    if (bucket.num_nodes > 0) {
                        have_node = true;
                        break;
                    }
                }
            }
        }
    }
    if (!have_node) {
        std::cerr << "timed out waiting for DHT routing table to add " << target_host << ":"
                  << target_port << "\n";
        return 1;
    }

    auto const put_cb = [pk, sk, desired_seq, ih, name](
                            lt::entry& item,
                            std::array<char, 64>& sig,
                            std::int64_t& seq,
                            std::string const& s) {
        lt::entry::dictionary_type dict;
        dict["ih"] = ih;
        if (!name.empty()) {
            dict["n"] = name;
        }
        item = lt::entry(std::move(dict));
        seq = desired_seq;
        std::vector<char> encoded;
        lt::bencode(std::back_inserter(encoded), item);
        auto signed_sig = lt::dht::sign_mutable_item(
            encoded, s, lt::dht::sequence_number(seq), pk, sk);
        sig = signed_sig.bytes;
    };

    ses.dht_put_item(pk.bytes, put_cb, salt);

    auto const deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    while (std::chrono::steady_clock::now() < deadline) {
        ses.wait_for_alert(std::chrono::milliseconds(200));
        std::vector<lt::alert*> alerts;
        ses.pop_alerts(&alerts);
        for (lt::alert* a : alerts) {
            if (auto* put = lt::alert_cast<lt::dht_put_alert>(a)) {
                if (put->public_key == pk.bytes) {
                    if (put->num_success >= 1) {
                        std::cout << "{\"pubkey\":\"" << encode_hex(pk.bytes.data(), 32)
                                  << "\",\"seq\":" << put->seq
                                  << ",\"num_success\":" << put->num_success << "}\n";
                        return 0;
                    }
                    std::cerr << "dht_put_alert failed: " << put->message() << "\n";
                    return 1;
                }
            }
        }
    }
    std::cerr << "timed out waiting for libtorrent dht_put_alert\n";
    return 1;
}
