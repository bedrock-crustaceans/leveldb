#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <map>
#include <sstream>
#include <string>
#include <vector>
#include <unistd.h>
#include "leveldb/db.h"
#include "leveldb/write_batch.h"
#include "leveldb/options.h"
#include "leveldb/filter_policy.h"

typedef unsigned long long u64;
struct Rng {
  u64 s;
  explicit Rng(u64 x) : s(x) {}
  u64 next() {
    s += 0x9E3779B97F4A7C15ULL;
    u64 z = s;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
  }
};
static u64 mix(u64 x) { return Rng(x).next(); }
static std::string key_for(u64 id) {
  std::string k;
  if (id % 4 == 0) {
    size_t len = 1 + id % 24;
    Rng r(id ^ 0xABCDEFULL);
    for (size_t i = 0; i < len; i++) k.push_back((char)(r.next() & 0xff));
  } else {
    char b[32];
    snprintf(b, sizeof b, "key-%08llu", id);
    k = b;
  }
  return k;
}
static std::string value_for(u64 vseed, size_t len) {
  std::string out;
  out.reserve(len);
  u64 h = 0;
  for (size_t i = 0; i < len; i++) {
    if (i % 8 == 0) h = mix(vseed ^ ((u64)(i / 8) * 0xD6E8FEB86659FD93ULL));
    unsigned char b = ((i / 64) % 2 == 0) ? (unsigned char)('a' + i % 26) : (unsigned char)((h >> ((i % 8) * 8)) & 0xff);
    out.push_back((char)b);
  }
  return out;
}
static u64 fnv(const leveldb::Slice& v) {
  u64 h = 0xcbf29ce484222325ULL;
  for (size_t i = 0; i < v.size(); i++) {
    h ^= (unsigned char)v[i];
    h *= 0x100000001b3ULL;
  }
  return h;
}
static bool g_small = false;
static size_t pick_len(Rng& r) {
  u64 p = r.next() % 1000;
  u64 q = r.next();
  if (g_small) return p < 30 ? 300 + q % 1700 : q % 200;
  if (p < 3) return 1 << 20;
  if (p < 30) return 1000 + q % 39000;
  return q % 300;
}
typedef std::map<std::string, std::pair<unsigned, u64>> Model;
static std::string hexs(const std::string& b) {
  std::string o;
  char t[4];
  for (unsigned char c : b) { snprintf(t, 4, "%02x", c); o += t; }
  return o;
}
static std::string unhex(const std::string& s) {
  std::string o;
  for (size_t i = 0; i + 1 < s.size(); i += 2) o.push_back((char)strtol(s.substr(i, 2).c_str(), nullptr, 16));
  return o;
}
static Model load_model(const char* p) {
  Model m;
  if (!strcmp(p, "-")) return m;
  std::ifstream f(p);
  std::string a; unsigned l; u64 h;
  while (f >> a >> l >> h) m[unhex(a)] = {l, h};
  return m;
}
static void save_model(const Model& m, const char* p) {
  std::ofstream f(p);
  for (auto& kv : m) f << hexs(kv.first) << " " << kv.second.first << " " << kv.second.second << "\n";
}
static bool has(int argc, char** argv, int from, const char* w) {
  for (int i = from; i < argc; i++) if (!strcmp(argv[i], w)) return true;
  return false;
}
#define CHECK(s) do { leveldb::Status _s = (s); if (!_s.ok()) { fprintf(stderr, "FAIL %s:%d %s\n", __FILE__, __LINE__, _s.ToString().c_str()); exit(2);} } while (0)

static leveldb::Options mkopts(int argc, char** argv, int from, bool create) {
  leveldb::Options o;
  o.create_if_missing = create;
  o.paranoid_checks = true;
  o.write_buffer_size = 256 << 10;
  o.max_file_size = 512 << 10;
  o.compression = has(argc, argv, from, "none") ? leveldb::kNoCompression : has(argc, argv, from, "zstd") ? leveldb::kZstdCompression : leveldb::kSnappyCompression;
  o.reuse_logs = has(argc, argv, from, "reuse");
  if (has(argc, argv, from, "bloom")) o.filter_policy = leveldb::NewBloomFilterPolicy(10);
  if (has(argc, argv, from, "bigbuf")) { o.write_buffer_size = 64 << 20; o.max_file_size = 64 << 20; }
  if (has(argc, argv, from, "small")) { g_small = true; o.write_buffer_size = 64 << 10; }
  return o;
}

int main(int argc, char** argv) {
  std::string cmd = argv[1];
  if (cmd == "write") {
    Model model = load_model(argv[3]);
    leveldb::DB* db;
    CHECK(leveldb::DB::Open(mkopts(argc, argv, 7, true), argv[2], &db));
    Rng r(strtoull(argv[5], 0, 10));
    size_t nops = strtoull(argv[6], 0, 10);
    leveldb::WriteOptions wo;
    for (size_t n = 0; n < nops; n++) {
      u64 kind = r.next() % 100;
      u64 id = r.next() % 30000;
      std::string key = key_for(id);
      if (kind < 75) {
        size_t len = pick_len(r);
        u64 vs = r.next();
        std::string v = value_for(vs, len);
        model[key] = {(unsigned)len, fnv(v)};
        CHECK(db->Put(wo, key, v));
      } else if (kind < 95) {
        model.erase(key);
        CHECK(db->Delete(wo, key));
      } else {
        leveldb::WriteBatch b;
        for (int j = 0; j < 3; j++) {
          u64 id2 = r.next() % 30000;
          std::string k2 = key_for(id2);
          size_t len = pick_len(r);
          u64 vs = r.next();
          std::string v = value_for(vs, len);
          model[k2] = {(unsigned)len, fnv(v)};
          b.Put(k2, v);
        }
        u64 id3 = r.next() % 30000;
        std::string k3 = key_for(id3);
        model.erase(k3);
        b.Delete(k3);
        CHECK(db->Write(wo, &b));
      }
    }
    if (has(argc, argv, 7, "compact")) db->CompactRange(nullptr, nullptr);
    for (int n = 0; n < 7; n++) {
      std::string p;
      db->GetProperty("leveldb.num-files-at-level" + std::to_string(n), &p);
      fprintf(stderr, "L%d=%s ", n, p.c_str());
    }
    fprintf(stderr, "\n");
    save_model(model, argv[4]);
    if (has(argc, argv, 7, "crash")) _exit(0);
    delete db;
  } else if (cmd == "dump") {
    leveldb::DB* db;
    CHECK(leveldb::DB::Open(mkopts(argc, argv, 4, false), argv[2], &db));
    leveldb::ReadOptions ro;
    ro.verify_checksums = true;
    Model fwd, rev;
    std::vector<std::string> fk, rk;
    leveldb::Iterator* it = db->NewIterator(ro);
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      fwd[it->key().ToString()] = {(unsigned)it->value().size(), fnv(it->value())};
      fk.push_back(it->key().ToString());
    }
    CHECK(it->status());
    for (it->SeekToLast(); it->Valid(); it->Prev()) {
      rev[it->key().ToString()] = {(unsigned)it->value().size(), fnv(it->value())};
      rk.push_back(it->key().ToString());
    }
    CHECK(it->status());
    delete it;
    std::vector<std::string> rk2(rk.rbegin(), rk.rend());
    if (fwd != rev || fk != rk2) { fprintf(stderr, "FWD/REV MISMATCH\n"); return 3; }
    int bad = 0, i = 0;
    for (auto& kv : fwd) {
      if (i++ % 7 == 0) {
        std::string v;
        leveldb::Status s = db->Get(ro, kv.first, &v);
        if (!s.ok() || v.size() != kv.second.first || fnv(v) != kv.second.second) bad++;
      }
    }
    for (u64 id = 0; id < 30000; id += 13) {
      std::string k = key_for(id), v;
      leveldb::Status s = db->Get(ro, k, &v);
      auto f = fwd.find(k);
      if (f == fwd.end()) { if (!s.IsNotFound()) bad++; }
      else if (!s.ok() || fnv(v) != f->second.second) bad++;
    }
    fprintf(stderr, "entries=%zu rev_ok get_mismatch=%d\n", fwd.size(), bad);
    save_model(fwd, argv[3]);
    delete db;
  } else if (cmd == "lockhold") {
    leveldb::DB* db;
    CHECK(leveldb::DB::Open(mkopts(argc, argv, 4, true), argv[2], &db));
    printf("held\n"); fflush(stdout);
    sleep(atoi(argv[3]));
    delete db;
  } else if (cmd == "lock") {
    leveldb::DB* db;
    leveldb::Status s = leveldb::DB::Open(mkopts(argc, argv, 3, false), argv[2], &db);
    printf("CPP OPEN %s\n", s.ok() ? "SUCCEEDED (lock not honoured)" : s.ToString().c_str());
    if (s.ok()) delete db;
  }
  return 0;
}
