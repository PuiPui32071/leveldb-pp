// PP_final: link this executable ONLY against the unchanged stock library.
#include <cstdio>
#include <cstdlib>
#include <memory>
#include "leveldb/db.h"
#include "leveldb/iterator.h"
#include "debugging/step12/fixture_data.h"
int main(int argc, char** argv) {
  if (argc != 2) return 2;
  leveldb::Options options; options.paranoid_checks = true;
  leveldb::DB* raw = nullptr;
  auto s = leveldb::DB::Open(options, argv[1], &raw);
  if (!s.ok()) { std::fprintf(stderr,"%s\n",s.ToString().c_str()); return 1; }
  std::unique_ptr<leveldb::DB> db(raw);
  leveldb::ReadOptions read; read.verify_checksums = true;
  std::unique_ptr<leveldb::Iterator> it(db->NewIterator(read)); it->SeekToFirst();
  for (int i=0;i<step12::kKeys;++i) {
    if (!it->Valid() || it->key().ToString()!=step12::Key(i) ||
        it->value().ToString()!=step12::Value(i)) return 1;
    it->Next();
  }
  if (it->Valid() || !it->status().ok()) return 1;
  std::printf("PASS stock-only reader keys=%d checksums=1\n",step12::kKeys);
}
