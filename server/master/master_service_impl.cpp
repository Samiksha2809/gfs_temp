#include "master_service_impl.hpp"
#include <grpcpp/grpcpp.h>
#include <iostream>
#include <shared_mutex>
#include <vector>
#include <sstream>
#include <algorithm>
#include <chrono>



using grpc::ClientContext;
using grpc::Status;



// Helper: Check if chunkserver is healthy (heartbeat within last 15 seconds)
bool MasterServiceImpl::IsChunkserverHealthy(const std::string& address) {
    std::shared_lock lock(chunkservers_mutex);
    
    auto it = std::find_if(chunkservers.begin(), chunkservers.end(),
                          [&address](const ChunkserverInfo& info) {
                              return info.address == address;
                          });
    
    if (it == chunkservers.end()) {
        return false;  // Chunkserver not registered
    }
    
    // Check if last heartbeat was recent (within 15 seconds)
    auto now = std::chrono::system_clock::now();
    auto time_since_heartbeat = std::chrono::duration_cast<std::chrono::seconds>(
        now - it->last_heartbeat).count();
    
    return time_since_heartbeat < 15;  // Consider healthy if heartbeat < 15s ago
}

// Helper: Select N healthy chunkservers for replication
std::vector<std::string> MasterServiceImpl::SelectReplicaChunkservers(int count) {
    std::shared_lock lock(chunkservers_mutex);
    std::vector<std::string> selected;
    
    // Filter to only healthy chunkservers
    std::vector<std::string> healthy;
    for (const auto& cs : chunkservers) {
        if (IsChunkserverHealthy(cs.address)) {
            healthy.push_back(cs.address);
        }
    }
    
    if (healthy.empty()) {
        return selected;  // No healthy chunkservers
    }
    
    // Simple round-robin selection (you can improve this later)
    // Start from next_chunkserver_index for load balancing
    for (int i = 0; i < count && i < healthy.size(); ++i) {
        int index = (next_chunkserver_index + i) % healthy.size();
        selected.push_back(healthy[index]);
    }
    
    return selected;
}

// Helper: Grant or renew lease for a chunk
void MasterServiceImpl::GrantLease(uint64_t chunk_handle, const std::string& primary_address) {
    std::unique_lock lock(chunk_leases_mutex);
    
    auto& lease = chunk_leases[chunk_handle];
    lease.primary_address = primary_address;
    lease.version++;  // Increment version on each grant/renewal
    lease.expiry_time = std::chrono::system_clock::now() + 
                        std::chrono::seconds(LEASE_DURATION_SECONDS);
    
    std::cout << "[MASTER] Granted lease version " << lease.version 
              << " for chunk " << chunk_handle 
              << " to " << primary_address << std::endl;
}

// Helper: Check if lease is still valid (not expired)
bool MasterServiceImpl::IsLeaseValid(uint64_t chunk_handle) {
    std::shared_lock lock(chunk_leases_mutex);
    
    auto it = chunk_leases.find(chunk_handle);
    if (it == chunk_leases.end()) {
        return false;  // No lease exists
    }
    
    auto now = std::chrono::system_clock::now();
    return now < it->second.expiry_time;  // Valid if not expired
}


// Helper to split a path into components
std::vector<std::string> split_path(const std::string& path) {
    std::vector<std::string> components;
    if (path == "/") {
        return components;
    }
    std::stringstream ss(path.substr(1)); // Skip the leading '/'
    std::string item;
    while (std::getline(ss, item, '/')) {
        if (!item.empty()) {
            components.push_back(item);
        }
    }
    return components;
}

// Helper to find an Inode given a path
Inode* find_inode(Inode* root, const std::string& path) {
    if (path == "/") {
        return root;
    }
    auto components = split_path(path);
    Inode* current = root;
    for (const auto& component : components) {
        auto it = current->children.find(component);
        if (it == current->children.end()) {
            return nullptr; // Not found
        }
        current = it->second.get();
    }
    return current;
}


MasterServiceImpl::MasterServiceImpl() {
    root = std::make_unique<Inode>("/", NodeType::DIRECTORY);
}

MasterServiceImpl::Status
MasterServiceImpl::CreateFile(ServerContext *context,
                                     const CreateFileRequest *request,
                                     CreateFileResponse *response) {
    const std::string &filename = request->filename();

    if (filename.empty() || filename[0] != '/') {
        return Status(grpc::StatusCode::INVALID_ARGUMENT, "Path must be absolute.");
    }

    std::unique_lock lock(files_mutex);

    auto components = split_path(filename);
    if (components.empty()) {
        return Status(grpc::StatusCode::INVALID_ARGUMENT, "Cannot create file at root.");
    }

    std::string new_filename = components.back();
    components.pop_back();

    Inode* parent = root.get();
    for (const auto& component : components) {
        auto it = parent->children.find(component);
        if (it == parent->children.end() || it->second->type != NodeType::DIRECTORY) {
            return Status(grpc::StatusCode::NOT_FOUND, "Parent directory does not exist.");
        }
        parent = it->second.get();
    }

    if (parent->children.count(new_filename)) {
        return Status(grpc::StatusCode::ALREADY_EXISTS, "File already exists.");
    }

    auto new_file = std::make_unique<Inode>(new_filename, NodeType::FILE);
    parent->children[new_filename] = std::move(new_file);

    std::cout << "[MASTER] Created file: " << filename << std::endl;
    response->set_success(true);
    return Status::OK;
}

MasterServiceImpl::Status
MasterServiceImpl::ListFiles(ServerContext *context,
                                    const ListFilesRequest *request,
                                    ListFilesResponse *response) {
    const std::string& path = request->path();
    std::shared_lock lock(files_mutex);

    Inode* inode = find_inode(root.get(), path);
    if (!inode || inode->type != NodeType::DIRECTORY) {
        return Status(grpc::StatusCode::NOT_FOUND, "Directory not found.");
    }

    std::cout << "[MASTER] Listing files in: " << path << std::endl;

    for (const auto &entry : inode->children) {
        response->add_filenames(entry.first);
    }

    return Status::OK;
}

MasterServiceImpl::Status
MasterServiceImpl::GetChunkLocation(ServerContext *context,
                                    const GetChunkLocationRequest *request,
                                    GetChunkLocationResponse *response) {
    const std::string &filename = request->filename();
    const int64_t chunk_index = request->chunk_index();
    const auto operation = request->operation();

    std::shared_lock file_lock(files_mutex);

    Inode* inode = find_inode(root.get(), filename);
    if (!inode || inode->type != NodeType::FILE) {
        return Status(grpc::StatusCode::NOT_FOUND, "File not found.");
    }

    if (operation == grpcfs::READ) {
        if (chunk_index >= inode->metadata.chunk_handles.size()) {
        return Status(grpc::StatusCode::OUT_OF_RANGE, "Chunk index out of range.");
    }
    uint64_t chunk_handle = inode->metadata.chunk_handles[chunk_index];
    response->set_chunk_handle(chunk_handle);

    // NEW: Return all replica locations for reading
    std::shared_lock locations_lock(chunk_locations_mutex);
    auto it = chunk_locations.find(chunk_handle);
    if (it == chunk_locations.end()) {
        return Status(grpc::StatusCode::INTERNAL, "Chunk location not found for handle.");
    }
    
    // Add all replica locations
    for (const auto& addr : it->second) {
        response->add_chunkserver_locations(addr);
    }
    
    // NEW: For reads, we don't need primary, but we can still return it
    // (helps with debugging)
    std::shared_lock leases_lock(chunk_leases_mutex);
    auto lease_it = chunk_leases.find(chunk_handle);
    if (lease_it != chunk_leases.end()) {
        response->set_primary_chunkserver(lease_it->second.primary_address);
    }

    } else { // WRITE
        file_lock.unlock(); // Unlock shared lock to acquire unique lock
    std::unique_lock unique_file_lock(files_mutex);

    // Re-find inode after unlocking, in case of changes
    inode = find_inode(root.get(), filename);
    if (!inode || inode->type != NodeType::FILE) {
        return Status(grpc::StatusCode::NOT_FOUND, "File not found.");
    }

    if (chunk_index != inode->metadata.chunk_handles.size()) {
        return Status(grpc::StatusCode::FAILED_PRECONDITION, 
                     "Invalid chunk index. Chunks must be written in sequence.");
    }

    // NEW: Select multiple chunkservers for replication
    std::shared_lock chunkservers_lock(chunkservers_mutex);
    if (chunkservers.empty()) {
        return Status(grpc::StatusCode::UNAVAILABLE, "No chunkservers available.");
    }
    
    // Select REPLICATION_FACTOR chunkservers (e.g., 3)
    auto replica_addresses = SelectReplicaChunkservers(REPLICATION_FACTOR);
    chunkservers_lock.unlock();
    
    if (replica_addresses.size() < REPLICATION_FACTOR) {
        return Status(grpc::StatusCode::UNAVAILABLE, 
                     "Not enough healthy chunkservers for replication.");
    }

    // Create new chunk handle
    uint64_t new_chunk_handle = next_chunk_handle++;
    inode->metadata.chunk_handles.push_back(new_chunk_handle);
    
    // NEW: Store all replica locations
    {
        std::unique_lock locations_lock(chunk_locations_mutex);
        chunk_locations[new_chunk_handle] = replica_addresses;
    }
    
    // NEW: Grant lease to first chunkserver (primary)
    std::string primary_address = replica_addresses[0];  // First replica = primary
    GrantLease(new_chunk_handle, primary_address);
    
    // NEW: Get lease information
    std::shared_lock leases_lock(chunk_leases_mutex);
    auto& lease = chunk_leases[new_chunk_handle];
    uint64_t lease_version = lease.version;
    auto expiry_timepoint = lease.expiry_time;
    leases_lock.unlock();
    
    // Convert expiry time to Unix timestamp (seconds since epoch)
    auto expiry_seconds = std::chrono::duration_cast<std::chrono::seconds>(
        expiry_timepoint.time_since_epoch()).count();

    // Set response
    response->set_chunk_handle(new_chunk_handle);
    
    // NEW: Add all replica locations
    for (const auto& addr : replica_addresses) {
        response->add_chunkserver_locations(addr);
    }
    
    // NEW: Set primary and lease info
    response->set_primary_chunkserver(primary_address);
    response->set_lease_version(lease_version);
    response->set_lease_expiry_seconds(expiry_seconds);

    std::cout << "[MASTER] Allocated chunk handle " << new_chunk_handle 
              << " with " << replica_addresses.size() << " replicas"
              << " (primary: " << primary_address << ")" << std::endl;
    }

    return Status::OK;
}

MasterServiceImpl::Status
MasterServiceImpl::Heartbeat(ServerContext *context,
                             const HeartbeatRequest *request,
                             HeartbeatResponse *response) {
  const std::string &address = request->chunkserver_address();
  std::cout << "Heartbeat received from chunkserver: " << address << std::endl;

  std::unique_lock lock(chunkservers_mutex);

  auto it = std::find_if(chunkservers.begin(), chunkservers.end(),
                         [&address](const ChunkserverInfo &info) {
                           return info.address == address;
                         });

  if (it != chunkservers.end()) {
    it->last_heartbeat = std::chrono::system_clock::now();
  } else {
    chunkservers.push_back({address, std::chrono::system_clock::now()});
    std::cout << "Registered new chunkserver: " << address << std::endl;
  }

  return Status::OK;
}

MasterServiceImpl::Status MasterServiceImpl::GetFileInfo(
    ServerContext *context, const GetFileInfoRequest *request,
    GetFileInfoResponse *response) {
  const std::string &path = request->filename();
  std::cout << "[MASTER] GetFileInfo called for: " << path << std::endl;

  std::shared_lock lock(files_mutex);

  Inode* inode = find_inode(root.get(), path);
  if (!inode) {
    return Status(grpc::StatusCode::NOT_FOUND, "File not found");
  }

  response->set_filename(inode->name);
  response->set_type(inode->type == NodeType::FILE ? grpcfs::FileType::FILE : grpcfs::FileType::DIRECTORY);

  if (inode->type == NodeType::DIRECTORY) {
      response->set_size_bytes(0); // Or some other conventional size for directories
  } else {
      // Calculate size based on chunks
      const auto& chunks = inode->metadata.chunk_handles;
      if (chunks.empty()) {
          response->set_size_bytes(0);
      } else {
          uint64_t full_chunks_size = (chunks.size() - 1) * 4096; // Assuming CHUNK_SIZE is 4096

            uint64_t last_chunk_handle = chunks.back();
          std::string chunkserver_address;
          {
              std::shared_lock loc_lock(chunk_locations_mutex);
              auto it = chunk_locations.find(last_chunk_handle);
              if (it == chunk_locations.end() || it->second.empty()) {
                  return Status(grpc::StatusCode::INTERNAL, "Location for last chunk not found.");
              }
              // Use first replica for size query
              chunkserver_address = it->second[0];
          }

          auto channel = grpc::CreateChannel(chunkserver_address, grpc::InsecureChannelCredentials());
          auto stub = grpcfs::Chunkserver::NewStub(channel);

          grpcfs::GetChunkSizeRequest size_request;
          size_request.set_chunk_handle(last_chunk_handle);
          grpcfs::GetChunkSizeResponse size_response;
          ClientContext size_context;
          Status size_status = stub->GetChunkSize(&size_context, size_request, &size_response);

          if (!size_status.ok()) {
              return Status(grpc::StatusCode::INTERNAL, "Failed to get size of last chunk from chunkserver.");
          }

          response->set_size_bytes(full_chunks_size + size_response.size_bytes());
      }
  }

  return Status::OK;
}

MasterServiceImpl::Status MasterServiceImpl::CreateDirectory(
    ServerContext *context, const CreateDirectoryRequest *request,
    CreateDirectoryResponse *response) {
    const std::string &path = request->path();

    if (path.empty() || path[0] != '/') {
        return Status(grpc::StatusCode::INVALID_ARGUMENT, "Path must be absolute.");
    }

    std::unique_lock lock(files_mutex);

    auto components = split_path(path);
    if (components.empty()) {
        return Status(grpc::StatusCode::INVALID_ARGUMENT, "Cannot create directory at root.");
    }

    std::string new_dirname = components.back();
    components.pop_back();

    Inode* parent = root.get();
    for (const auto& component : components) {
        auto it = parent->children.find(component);
        if (it == parent->children.end() || it->second->type != NodeType::DIRECTORY) {
            return Status(grpc::StatusCode::NOT_FOUND, "Parent directory does not exist.");
        }
        parent = it->second.get();
    }

    if (parent->children.count(new_dirname)) {
        return Status(grpc::StatusCode::ALREADY_EXISTS, "Directory already exists.");
    }

    auto new_dir = std::make_unique<Inode>(new_dirname, NodeType::DIRECTORY);
    parent->children[new_dirname] = std::move(new_dir);

    std::cout << "[MASTER] Created directory: " << path << std::endl;
    response->set_success(true);
    return Status::OK;
}

MasterServiceImpl::Status MasterServiceImpl::Utimens(
    ServerContext *context, const UtimensRequest *request,
    UtimensResponse *response) {
    const std::string &path = request->path();
    std::cout << "[MASTER] Utimens called for: " << path << std::endl;

    std::unique_lock lock(files_mutex);

    Inode* inode = find_inode(root.get(), path);
    if (!inode) {
        return Status(grpc::StatusCode::NOT_FOUND, "File not found");
    }

    inode->st_atim.tv_sec = request->atime().seconds();
    inode->st_atim.tv_nsec = request->atime().nanos();
    inode->st_mtim.tv_sec = request->mtime().seconds();
    inode->st_mtim.tv_nsec = request->mtime().nanos();

    response->set_success(true);
    return Status::OK;
}

