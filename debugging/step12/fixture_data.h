// PP_final: deterministic correctness data, shared with the stock-only reader.
#ifndef LEVELDB_STEP12_FIXTURE_DATA_H_
#define LEVELDB_STEP12_FIXTURE_DATA_H_
#include <cstdint>
#include <cstdio>
#include <string>
namespace step12 {
constexpr int kKeys = 20000;
inline std::string Key(int i) {
  char key[32]; std::snprintf(key, sizeof(key), "%016d", i); return key;
}
inline std::string Value(int i) {
  uint64_t x = static_cast<uint64_t>(i + 1) * 100003;
  std::string value(1024, '\0');
  for (char& c : value) { x ^= x << 13; x ^= x >> 7; x ^= x << 17; c = static_cast<char>(x); }
  return value;
}
}  // namespace step12
#endif
