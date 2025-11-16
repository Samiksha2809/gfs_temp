#pragma once

#include "grpcfs.grpc.pb.h"
#include "grpcfs.pb.h"
#include <cstdint>
#include <shared_mutex>
#include <map>
#include <memory>
#include <vector>
#include <chrono>
#include <string>


struct FileMetadata {
    std::vector<uint64_t> chunk_handles;
    // future: timestamps, permissions, replication info, etc.
};

enum class NodeType { FILE, DIRECTORY };

struct Inode {
    std::string name;
    NodeType type;
    struct timespec st_atim;
    struct timespec st_mtim;
    FileMetadata metadata; // For files
    std::map<std::string, std::unique_ptr<Inode>> children; // For directories

    Inode(const std::string& name, NodeType type) : name(name), type(type) {
        clock_gettime(CLOCK_REALTIME, &st_atim);
        st_mtim = st_atim;
    }
};



// Info about a live chunkserver
struct ChunkserverInfo {
  std::string address;
  std::chrono::system_clock::time_point last_heartbeat;
  // TODO: more info like free space, chunk handles,
  // etc.
};

// NEW: Information about a chunk lease
struct ChunkLease {
    std::string primary_address;  // Which chunkserver holds the lease
    std::chrono::system_clock::time_point expiry_time;  // When it expires
    uint64_t version;  // Version number (increments on each new lease)
    
    ChunkLease() : version(1), expiry_time(std::chrono::system_clock::now()) {}
};

// Logic and data behind the server's behavior.
class MasterServiceImpl final : public grpcfs::Master::Service {
 public:
    MasterServiceImpl();

  // Namespace Aliases
  using Status = grpc::Status;
  using ServerContext = grpc::ServerContext;
  using CreateFileRequest = grpcfs::CreateFileRequest;
  using CreateFileResponse = grpcfs::CreateFileResponse;
  using ListFilesRequest = grpcfs::ListFilesRequest;
  using ListFilesResponse = grpcfs::ListFilesResponse;
  using GetChunkLocationRequest = grpcfs::GetChunkLocationRequest;
  using GetChunkLocationResponse = grpcfs::GetChunkLocationResponse;
  using HeartbeatRequest = grpcfs::HeartbeatRequest;
  using HeartbeatResponse = grpcfs::HeartbeatResponse;
  using GetFileInfoRequest = grpcfs::GetFileInfoRequest;
  using GetFileInfoResponse = grpcfs::GetFileInfoResponse;
  using CreateDirectoryRequest = grpcfs::CreateDirectoryRequest;
  using CreateDirectoryResponse = grpcfs::CreateDirectoryResponse;
  using UtimensRequest = grpcfs::UtimensRequest;
  using UtimensResponse = grpcfs::UtimensResponse;

  //Counter for generating unique chunk handles
  //TODO: make it persistent across restarts
  uint64_t next_chunk_handle = 1; // Start from 1, 0 can be reserved for invalid/special cases

  

  // RPCs
  Status CreateFile(ServerContext *context, const CreateFileRequest *request,
                    CreateFileResponse *response) override;

  Status ListFiles(ServerContext *context, const ListFilesRequest *request,
                   ListFilesResponse *response) override;

  Status GetChunkLocation(ServerContext *context,
                          const GetChunkLocationRequest *request,
                          GetChunkLocationResponse *response) override;

  Status Heartbeat(ServerContext *context, const HeartbeatRequest *request,
                   HeartbeatResponse *response) override;

  Status GetFileInfo(ServerContext *context,
                     const grpcfs::GetFileInfoRequest *request,
                     grpcfs::GetFileInfoResponse *response) override;

  Status CreateDirectory(ServerContext *context, const CreateDirectoryRequest *request,
                    CreateDirectoryResponse *response) override;

  Status Utimens(ServerContext *context, const UtimensRequest *request,
                    UtimensResponse *response) override;

  std::unique_ptr<Inode> root;
  //for locking
  std::shared_mutex files_mutex;
  
  // Manages active chunkservers
  std::vector<ChunkserverInfo> chunkservers;
  // Mutex to protect the chunkservers vector
  std::shared_mutex chunkservers_mutex;
  size_t next_chunkserver_index = 0;

  // Constants for lease management
static constexpr int REPLICATION_FACTOR = 3;  // Store 3 copies of each chunk
static constexpr int LEASE_DURATION_SECONDS = 60;  // Lease lasts 60 seconds

// NEW: Maps chunk handle to list of chunkserver addresses (all replicas)
std::map<uint64_t, std::vector<std::string>> chunk_locations;
std::shared_mutex chunk_locations_mutex;

// NEW: Maps chunk handle to its lease information
std::map<uint64_t, ChunkLease> chunk_leases;
std::shared_mutex chunk_leases_mutex;

 private:
  // Helper: Check if a chunkserver is healthy (has sent heartbeat recently)
  bool IsChunkserverHealthy(const std::string& address);
  
  // Helper: Select N healthy chunkservers for replication
  std::vector<std::string> SelectReplicaChunkservers(int count);
  
  // Helper: Grant or renew lease for a chunk
  void GrantLease(uint64_t chunk_handle, const std::string& primary_address);
  
  // Helper: Check if lease is still valid
  bool IsLeaseValid(uint64_t chunk_handle);
};
