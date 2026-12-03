// PP_final: deterministic backend/progress regressions, not performance tests.
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <thread>
#include <unistd.h>
#if LEVELDB_RANGE_OPENMP
#include <omp.h>
#endif
#include "gtest/gtest.h"
#include "db/db_impl.h"
#include "db/filename.h"
#include "db/log_writer.h"
#include "db/range_backend_observer.h"
#include "db/version_edit.h"
#include "debugging/step12/fixture_data.h"
#include "leveldb/table_builder.h"

namespace leveldb {
namespace {
using namespace std::chrono_literals;
#define REQUIRE(x) do { if (!(x)) { std::fprintf(stderr,"FAIL %s:%d: %s\n",__FILE__,__LINE__,#x); std::abort(); } } while(false)
void Copy(const std::string& from,const std::string& to) {
  std::error_code e; std::filesystem::copy(from,to,std::filesystem::copy_options::recursive,e); REQUIRE(!e);
}
struct Trace {
  std::mutex mu; std::condition_variable cv;
  std::map<std::string,int> count;
  std::vector<std::string> bounds, events;
  std::set<std::thread::id> worker_ids;
  std::thread::id coordinator;
  bool block_workers=false, free_workers=false, block_gate=false, free_gate=false;
  bool flush_thread_correct=true, roles_correct=true, joined=false;
  int ranges=0, team=0, parked=0, finished=0;
  std::atomic<bool> in_flush{false};
  std::shared_ptr<RangeBackendObserver> Observer() {
    auto o=std::make_shared<RangeBackendObserver>();
    o->notify=[this](const RangeBackendEvent& e){
      std::unique_lock<std::mutex> l(mu);
      ++count[e.name]; events.push_back(std::string(e.name)+" ranges="+std::to_string(e.ranges)+" team="+std::to_string(e.team)+" worker="+std::to_string(e.worker));
      if (std::string(e.name)=="PlanReady") { bounds=*e.bounds; ranges=e.ranges; }
      if (std::string(e.name)=="TeamReady" || std::string(e.name)=="TeamRejected") team=e.team;
      if (std::string(e.name)=="CoordinatorStart") coordinator=std::this_thread::get_id();
      if (std::string(e.name)=="ExecutionJoined") joined=true;
      if (std::string(e.name)=="FlushBegin") { in_flush=true; flush_thread_correct &= coordinator==std::this_thread::get_id() && !joined; }
      if (std::string(e.name)=="FlushEnd") in_flush=false;
      if (std::string(e.name)=="GateQuiescent") { parked=e.parked; finished=e.finished; }
      if (std::string(e.name)=="WorkerStart") worker_ids.insert(std::this_thread::get_id());
#if LEVELDB_RANGE_OPENMP
      if(std::string(e.name)=="CoordinatorStart" || std::string(e.name)=="FlushBegin")
        roles_correct &= omp_get_thread_num()==0 && omp_get_level()==1;
      if(std::string(e.name)=="WorkerStart")
        roles_correct &= omp_get_thread_num()==e.worker+1 && omp_get_num_threads()==e.ranges+1;
#endif
      cv.notify_all();
      if (std::string(e.name)=="WorkerStart" && block_workers)
        REQUIRE(cv.wait_for(l,15s,[&]{return free_workers;}));
      if (std::string(e.name)=="GateQuiescent" && block_gate)
        REQUIRE(cv.wait_for(l,15s,[&]{return free_gate;}));
    }; return o;
  }
  void Wait(const char* event,int n=1) {
    std::unique_lock<std::mutex> l(mu); REQUIRE(cv.wait_for(l,15s,[&]{return count[event]>=n;}));
  }
  void WorkersGo() { std::lock_guard<std::mutex> l(mu); free_workers=true; cv.notify_all(); }
  void GateGo() { std::lock_guard<std::mutex> l(mu); free_gate=true; cv.notify_all(); }
};
struct TestEnv;
struct TestFile : WritableFile {
  std::unique_ptr<WritableFile> base; TestEnv* env; bool is_flush, first=true;
  TestFile(WritableFile* b,TestEnv* e,bool f):base(b),env(e),is_flush(f){}
  Status Append(const Slice&) override;
  Status Close() override{return base->Close();}
  Status Flush() override{return base->Flush();}
  Status Sync() override;
};
struct TestEnv : EnvWrapper {
  Trace* trace; bool nested=false, overlap=false;
  bool defer_background=false, background_go=false;
  std::atomic<int> fault{0}, failures{0}; // 1 worker Sync, 2 coordinator flush Sync.
  std::mutex mu; std::condition_variable cv; std::set<std::thread::id> appenders;
  explicit TestEnv(Trace* t):EnvWrapper(Env::Default()),trace(t){}
  Status NewWritableFile(const std::string& p,WritableFile** out) override {
    Status s=target()->NewWritableFile(p,out);
    if (s.ok() && p.size()>4 && p.substr(p.size()-4)==".ldb")
      *out=new TestFile(*out,this,trace->in_flush.load());
    return s;
  }
  void Schedule(void (*fn)(void*),void* arg) override {
    if(nested || defer_background)StartThread(fn,arg);
    else target()->Schedule(fn,arg);
  }
  void StartThread(void (*fn)(void*),void* arg) override {
    if(defer_background) {
      struct Work {TestEnv* env;void (*fn)(void*);void* arg;};
      auto work=new Work{this,fn,arg};
      target()->StartThread([](void* p){std::unique_ptr<Work> w(static_cast<Work*>(p));
        {std::unique_lock<std::mutex> l(w->env->mu);
         REQUIRE(w->env->cv.wait_for(l,15s,[&]{return w->env->background_go;}));}
        w->fn(w->arg);
      },work);return;
    }
#if LEVELDB_RANGE_OPENMP
    if (nested) {
      struct Work {void (*fn)(void*);void* arg;};
      auto work=new Work{fn,arg};
      target()->StartThread([](void* p){std::unique_ptr<Work> w(static_cast<Work*>(p));
#pragma omp parallel num_threads(1)
        { w->fn(w->arg); }
      },work);return;
    }
#endif
    target()->StartThread(fn,arg);
  }
};
Status TestFile::Append(const Slice& s) {
  if (first && env->overlap && !is_flush) {
    first=false; std::unique_lock<std::mutex> l(env->mu);
    env->appenders.insert(std::this_thread::get_id()); env->cv.notify_all();
    if (!env->cv.wait_for(l,15s,[&]{return env->appenders.size()>=2;}))
      return Status::IOError("two output workers did not overlap");
  }
  return base->Append(s);
}
Status TestFile::Sync() {
  int expected=is_flush?2:1;
  if (env->fault.compare_exchange_strong(expected,0)) {
    ++env->failures; return Status::IOError("step12 injected Sync failure");
  }
  return base->Sync();
}

class RangeBackendTest : public testing::Test {
 protected:
  static std::string fixture;
  static void SetUpTestSuite() {
    fixture="/tmp/step12-fixture-"+std::to_string(getpid());
    auto env=Env::Default(); REQUIRE(env->CreateDir(fixture).ok());
    Options o; InternalKeyComparator cmp(BytewiseComparator());o.comparator=&cmp;
    WritableFile* raw; REQUIRE(env->NewWritableFile(TableFileName(fixture,10),&raw).ok());
    std::unique_ptr<WritableFile> f(raw); TableBuilder b(o,f.get());
    for(int i=0;i<step12::kKeys;++i) b.Add(InternalKey(step12::Key(i),i+1,kTypeValue).Encode(),step12::Value(i));
    REQUIRE(b.Finish().ok());REQUIRE(f->Sync().ok());REQUIRE(f->Close().ok());
    VersionEdit edit;edit.SetComparatorName(BytewiseComparator()->Name());edit.SetLogNumber(0);
    edit.SetNextFile(100);edit.SetLastSequence(step12::kKeys);
    edit.AddFile(2,10,b.FileSize(),InternalKey(step12::Key(0),1,kTypeValue),InternalKey(step12::Key(step12::kKeys-1),step12::kKeys,kTypeValue));
    REQUIRE(env->NewWritableFile(DescriptorFileName(fixture,1),&raw).ok());
    f.reset(raw);log::Writer writer(f.get());std::string record;edit.EncodeTo(&record);
    REQUIRE(writer.AddRecord(record).ok());REQUIRE(f->Sync().ok());REQUIRE(f->Close().ok());
    REQUIRE(SetCurrentFile(env,fixture,1).ok());
  }
  static std::atomic<int> serial;
  Trace trace;
  TestEnv env{&trace};
  std::unique_ptr<DB> db;
  std::string path;
  bool marker_written=false;
  Options OptionsFor(int r,bool pause) {
    Options o;o.env=&env;o.paranoid_checks=true;o.key_range_workers=r;
    o.key_range_pause_on_flush=pause;o.write_buffer_size=4<<20;o.max_file_size=2<<20;
    return o;
  }
  void Open(int r,bool pause=false) {
    path=fixture+"-case-"+std::to_string(serial++);Copy(fixture,path);
    DB* raw;REQUIRE(DB::Open(OptionsFor(r,pause),path,&raw).ok());db.reset(raw);
    Impl()->TEST_SetRangeBackendObserver(trace.Observer());
  }
  DBImpl* Impl(){return static_cast<DBImpl*>(db.get());}
  void Compact(){Impl()->TEST_CompactRange(2,nullptr,nullptr);}
  void PutMarker(){REQUIRE(db->Put(WriteOptions(),"0000000000010000m","flush").ok());marker_written=true;}
  void Verify() {
    ReadOptions ro;ro.verify_checksums=true;
    for(int i=0;i<step12::kKeys;++i){std::string v;REQUIRE(db->Get(ro,step12::Key(i),&v).ok());REQUIRE(v==step12::Value(i));}
    if(marker_written){std::string v;REQUIRE(db->Get(ro,"0000000000010000m",&v).ok());REQUIRE(v=="flush");}
  }
  void ReopenAndVerify() {
    db.reset();DB* raw;REQUIRE(DB::Open(OptionsFor(0,false),path,&raw).ok());db.reset(raw);Verify();
  }
  void Export(int r) {
    const char* out=std::getenv("STEP12_EXPORT_DIR");if(!out)return;
    std::filesystem::create_directories(out);
    if(!std::filesystem::exists(std::string(out)+"/input-fixture"))Copy(fixture,std::string(out)+"/input-fixture");
    std::ofstream bounds(std::string(out)+"/bounds-r"+std::to_string(r)+".txt",std::ios::binary);
    for(auto& s:trace.bounds) bounds<<s<<'\n';
    std::unique_ptr<Iterator> it(Impl()->TEST_NewInternalIterator());
    std::ofstream dump(std::string(out)+"/internal-r"+std::to_string(r)+".dump",std::ios::binary);
    for(it->SeekToFirst();it->Valid();it->Next()){
      dump<<it->key().size()<<':';dump.write(it->key().data(),it->key().size());
      dump<<it->value().size()<<':';dump.write(it->value().data(),it->value().size());
    }REQUIRE(it->status().ok());it.reset();dump.close();db.reset();
    Copy(path,std::string(out)+"/db-r"+std::to_string(r));
    std::ofstream events(std::string(out)+"/events-r"+std::to_string(r)+".txt");for(auto& e:trace.events)events<<e<<'\n';
  }
  ~RangeBackendTest() override {
    if(db){trace.WorkersGo();trace.GateGo();db.reset();}
    if(const char* out=std::getenv("STEP12_EXPORT_DIR")) {
      std::filesystem::create_directories(out);
      const auto* info=testing::UnitTest::GetInstance()->current_test_info();
      std::ofstream log(std::string(out)+"/trace-"+info->name()+".txt");
      for(auto& e:trace.events)log<<e<<'\n';
      log<<"gate parked="<<trace.parked<<" finished="<<trace.finished
         <<" flush_thread_correct="<<trace.flush_thread_correct
         <<" roles_correct="<<trace.roles_correct<<'\n';
    }
    if(!path.empty())DestroyDB(path,Options());
  }
};
std::string RangeBackendTest::fixture;
std::atomic<int> RangeBackendTest::serial{0};

// Each variant checks a real 20MB fixture, all ranges and concurrent output.
#define RANGE_TEST(R) TEST_F(RangeBackendTest, Range##R##PlannerAndOutput) { \
 Open(R);env.overlap=(R>1);Compact();Verify(); \
 EXPECT_EQ(trace.ranges,R);EXPECT_EQ(trace.count["WorkerStart"],R); \
 EXPECT_EQ(trace.worker_ids.size(),static_cast<size_t>(R)); \
 EXPECT_EQ(trace.worker_ids.count(trace.coordinator),0u); \
 EXPECT_TRUE(trace.roles_correct); \
 EXPECT_EQ(trace.count["InstallAttempt"],1); \
 EXPECT_EQ(trace.count["ExecutionJoined"],1); \
 EXPECT_EQ(trace.count["TeamRejected"],0); \
 if(LEVELDB_RANGE_OPENMP)EXPECT_EQ(trace.team,R+1); \
 if(R>1)EXPECT_GE(env.appenders.size(),2u);Export(R); }
RANGE_TEST(1)
RANGE_TEST(2)
RANGE_TEST(4)
RANGE_TEST(8)

TEST_F(RangeBackendTest, WorkerErrorCancelsWithoutInstallation) {
 Open(4);env.fault=1;Compact();EXPECT_EQ(env.failures,1);
 EXPECT_EQ(trace.count["InstallAttempt"],0);EXPECT_EQ(trace.count["WorkerFinished"],4);
 EXPECT_EQ(trace.count["ExecutionJoined"],1);ReopenAndVerify();
}

// A writer makes imm_ while every range worker is held at its start.
// GateQuiescent is deliberately held to prove flush cannot begin prematurely.
TEST_F(RangeBackendTest, CoordinatorFlushAndPauseGate) {
 trace.block_workers=trace.block_gate=true;Open(2,true);
 std::thread compact([&]{Compact();});trace.Wait("WorkerStart",2);trace.Wait("CoordinatorStart");
 PutMarker();Status flushed;
 std::thread writer([&]{flushed=Impl()->TEST_CompactMemTable();});
 trace.Wait("GatePauseRequested");trace.WorkersGo();trace.Wait("GateQuiescent");
 {std::lock_guard<std::mutex> l(trace.mu);EXPECT_EQ(trace.parked+trace.finished,2);EXPECT_EQ(trace.count["FlushBegin"],0);}
 trace.GateGo();writer.join();compact.join();EXPECT_TRUE(flushed.ok());
 EXPECT_TRUE(trace.flush_thread_correct);EXPECT_GE(trace.count["FlushBegin"],1);
 EXPECT_TRUE(trace.roles_correct);
 EXPECT_EQ(trace.count["InstallAttempt"],1);EXPECT_GE(trace.count["GateReleased"],1);Verify();
}

TEST_F(RangeBackendTest, CoordinatorFlushWithoutPauseKeepsProgress) {
 trace.block_workers=true;Open(2,false);
 std::thread compact([&]{Compact();});trace.Wait("WorkerStart",2);trace.Wait("CoordinatorStart");
 PutMarker();Status flushed;
 std::thread writer([&]{flushed=Impl()->TEST_CompactMemTable();});
 trace.Wait("FlushEnd");writer.join();
 {std::lock_guard<std::mutex> l(trace.mu);EXPECT_EQ(trace.count["WorkerFinished"],0);EXPECT_EQ(trace.count["GatePauseRequested"],0);}
 EXPECT_TRUE(flushed.ok());trace.WorkersGo();compact.join();
 EXPECT_TRUE(trace.flush_thread_correct);EXPECT_TRUE(trace.roles_correct);
 EXPECT_EQ(trace.count["InstallAttempt"],1);Verify();
}

TEST_F(RangeBackendTest, FlushErrorReleasesGateAndCancels) {
 trace.block_workers=true;Open(2,true);
 std::thread compact([&]{Compact();});trace.Wait("WorkerStart",2);trace.Wait("CoordinatorStart");
 PutMarker();env.fault=2;Status flushed;
 std::thread writer([&]{flushed=Impl()->TEST_CompactMemTable();});
 trace.Wait("GatePauseRequested");trace.WorkersGo();writer.join();compact.join();
 EXPECT_FALSE(flushed.ok());EXPECT_EQ(env.failures,1);EXPECT_EQ(trace.count["InstallAttempt"],0);
 EXPECT_EQ(trace.count["WorkerFinished"],2);EXPECT_GE(trace.count["GateReleased"],1);ReopenAndVerify();
}

TEST_F(RangeBackendTest, ShutdownWhileGatePausedMakesProgress) {
 trace.block_workers=trace.block_gate=true;Open(2,true);
 std::thread compact([&]{Compact();});trace.Wait("WorkerStart",2);trace.Wait("CoordinatorStart");
 PutMarker();Status flushed;
 std::thread writer([&]{flushed=Impl()->TEST_CompactMemTable();});
 trace.Wait("GatePauseRequested");trace.WorkersGo();trace.Wait("GateQuiescent");
 Impl()->TEST_RequestRangeShutdown();trace.GateGo();writer.join();compact.join();
 EXPECT_EQ(trace.count["InstallAttempt"],0);EXPECT_EQ(trace.count["WorkerFinished"],2);
 EXPECT_GE(trace.count["GateReleased"],1);ReopenAndVerify();
}

TEST_F(RangeBackendTest, DestructorWaitsForActiveBackgroundRanges) {
 // An oversized L1 table overlapping L2 schedules a non-trivial automatic
 // compaction. Delay BGWork until the observer is installed; no API caller
 // remains active when delete starts.
 path=fixture+"-case-"+std::to_string(serial++);Copy(fixture,path);
 std::error_code ec;std::filesystem::copy_file(TableFileName(path,10),TableFileName(path,11),ec);REQUIRE(!ec);
 uint64_t bytes;REQUIRE(Env::Default()->GetFileSize(TableFileName(path,10),&bytes).ok());
 VersionEdit edit;edit.SetComparatorName(BytewiseComparator()->Name());edit.SetLogNumber(0);
 edit.SetNextFile(100);edit.SetLastSequence(step12::kKeys);
 for(int level:{1,2})edit.AddFile(level,level==1?10:11,bytes,
   InternalKey(step12::Key(0),1,kTypeValue),InternalKey(step12::Key(step12::kKeys-1),step12::kKeys,kTypeValue));
 WritableFile* rawfile;REQUIRE(Env::Default()->NewWritableFile(DescriptorFileName(path,1),&rawfile).ok());
 {std::unique_ptr<WritableFile> f(rawfile);log::Writer w(f.get());std::string record;edit.EncodeTo(&record);
 REQUIRE(w.AddRecord(record).ok());REQUIRE(f->Sync().ok());REQUIRE(f->Close().ok());}
 env.defer_background=true;trace.block_workers=true;DB* raw;
 REQUIRE(DB::Open(OptionsFor(2,false),path,&raw).ok());db.reset(raw);DBImpl* impl=Impl();
 impl->TEST_SetRangeBackendObserver(trace.Observer());
 {std::lock_guard<std::mutex> l(env.mu);env.background_go=true;env.cv.notify_all();}
 trace.Wait("WorkerStart",2);raw=db.release();std::thread closer([raw]{delete raw;});
 auto deadline=std::chrono::steady_clock::now()+10s;
 while(!impl->TEST_IsShuttingDown() && std::chrono::steady_clock::now()<deadline)std::this_thread::yield();
 REQUIRE(impl->TEST_IsShuttingDown());trace.WorkersGo();closer.join();env.defer_background=false;
 EXPECT_EQ(trace.count["WorkerFinished"],2);EXPECT_EQ(trace.count["InstallAttempt"],0);ReopenAndVerify();
}

#if LEVELDB_RANGE_OPENMP
TEST_F(RangeBackendTest, NestedInvocationFailsBeforeWork) {
 env.nested=true;Open(2);Compact();
 EXPECT_EQ(trace.count["TeamRejected"],1);EXPECT_EQ(trace.count["WorkerStart"],0);
 EXPECT_EQ(trace.count["InstallAttempt"],0);env.nested=false;ReopenAndVerify();
}
TEST_F(RangeBackendTest, InsufficientTeamFailsBeforeWork) {
 if(!std::getenv("STEP12_EXPECT_TEAM_REJECT"))GTEST_SKIP()<<"Separate constrained-runtime CTest";
 const int dynamic_before=omp_get_dynamic();Open(1);Compact();
 EXPECT_EQ(trace.count["TeamRejected"],1);EXPECT_EQ(trace.count["WorkerStart"],0);
 EXPECT_EQ(trace.count["InstallAttempt"],0);EXPECT_LT(trace.team,2);
 EXPECT_EQ(omp_get_dynamic(),dynamic_before);ReopenAndVerify();
}
TEST_F(RangeBackendTest, DynamicTeamEitherCompleteOrRejectsBeforeWork) {
 if(!std::getenv("STEP12_DYNAMIC_TEST"))GTEST_SKIP()<<"Separate dynamic-runtime CTest";
 const int dynamic_before=omp_get_dynamic();Open(8);Compact();
 if(trace.count["TeamRejected"]){EXPECT_EQ(trace.count["WorkerStart"],0);EXPECT_EQ(trace.count["InstallAttempt"],0);EXPECT_LT(trace.team,9);}
 else {EXPECT_EQ(trace.team,9);EXPECT_EQ(trace.count["WorkerStart"],8);EXPECT_EQ(trace.count["InstallAttempt"],1);}
 EXPECT_EQ(omp_get_dynamic(),dynamic_before);ReopenAndVerify();
}
#endif
} // namespace
} // namespace leveldb
