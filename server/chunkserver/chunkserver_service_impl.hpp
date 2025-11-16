#pragma once

#include <map>
#include <shared_mutex>
#include <string>

#include "grpcfs.grpc.pb.h"
#include "grpcfs.pb.h"


  std::string self_address;
// NEW: Track pending writes (for PrepareWrite/CommitWrite protocol)
struct PendingWrite {
    std::string data;
    uint64_t sequence;
    bool prepared;
    
    PendingWrite() : sequence(0), prepared(false) {}
};

// NEW: Track lease information for chunks this chunkserver knows about
struct ChunkLeaseInfo {
    uint64_t version;
    std::chrono::system_clock::time_point expiry;
    
    ChunkLeaseInfo() : version(0) {}
};
// Logic and data behind the chunkserver's behavior.
class ChunkserverServiceImpl final : public grpcfs::Chunkserver::Service {
public:
  explicit ChunkserverServiceImpl(const std::string &data_dir);


private:
  // Namespace Aliases
  using Status = grpc::Status;
  using ServerContext = grpc::ServerContext;
  using ReadChunkRequest = grpcfs::ReadChunkRequest;
  using ReadChunkResponse = grpcfs::ReadChunkResponse;
  using WriteChunkRequest = grpcfs::WriteChunkRequest;
  using WriteChunkResponse = grpcfs::WriteChunkResponse;
  using GetChunkSizeRequest = grpcfs::GetChunkSizeRequest;
  using GetChunkSizeResponse = grpcfs::GetChunkSizeResponse;
    using PrepareWriteRequest = grpcfs::PrepareWriteRequest;
  using PrepareWriteResponse = grpcfs::PrepareWriteResponse;
  using CommitWriteRequest = grpcfs::CommitWriteRequest;
  using CommitWriteResponse = grpcfs::CommitWriteResponse;




  // RPCs
  Status ReadChunk(ServerContext *context, const ReadChunkRequest *request,
                   ReadChunkResponse *response) override;

  Status WriteChunk(ServerContext *context, const WriteChunkRequest *request,
                    WriteChunkResponse *response) override;

  Status GetChunkSize(ServerContext *context, const GetChunkSizeRequest *request,
                    GetChunkSizeResponse *response) override;
    // NEW RPCs
  Status PrepareWrite(ServerContext *context, const PrepareWriteRequest *request,
                     PrepareWriteResponse *response) override;
  
  Status CommitWrite(ServerContext *context, const CommitWriteRequest *request,
                    CommitWriteResponse *response) override;

  // Helper to get the full path for a chunk file.
  std::string GetChunkFilename(uint64_t chunk_handle);

  const std::string data_root;
  std::shared_mutex chunk_mutex;

  
  // NEW: Track pending writes per chunk (for prepare/commit protocol)
  std::map<uint64_t, PendingWrite> pending_writes;
  std::shared_mutex pending_writes_mutex;

// Replica list pushed from master (you must populate this on heartbeat)
std::map<uint64_t, std::vector<std::string>> chunk_locations;
std::shared_mutex chunk_locations_mutex;

  
  // NEW: Track lease versions (to validate writes)
  std::map<uint64_t, ChunkLeaseInfo> chunk_leases;
  std::shared_mutex chunk_leases_mutex;
  
  // NEW: Write sequence number per chunk (for ordering)
  std::map<uint64_t, uint64_t> chunk_write_sequences;
  std::shared_mutex sequences_mutex;
};
