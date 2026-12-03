// PP_final: internal correctness observer, null by default. No installed API.
#ifndef STORAGE_LEVELDB_DB_RANGE_BACKEND_OBSERVER_H_
#define STORAGE_LEVELDB_DB_RANGE_BACKEND_OBSERVER_H_
#include <functional>
#include <string>
#include <vector>
namespace leveldb {
struct RangeBackendEvent {
  const char* name;
  int worker = -1;
  int ranges = 0;
  int team = 0;
  int parked = 0;
  int finished = 0;
  const std::vector<std::string>* bounds = nullptr;
};
struct RangeBackendObserver {
  // Callbacks may be concurrent. Observers must synchronize their own state.
  // InstallAttempt and FlushBegin/FlushEnd run under the DB mutex and must
  // only record events (never block or enter the DB). Execution/gate events
  // run outside both mutexes; deterministic tests may wait there.
  std::function<void(const RangeBackendEvent&)> notify;
};
}  // namespace leveldb
#endif
