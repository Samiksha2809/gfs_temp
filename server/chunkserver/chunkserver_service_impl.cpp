#include "chunkserver_service_impl.hpp"

#include <filesystem>
#include <fstream>
#include <sstream>
#include <shared_mutex>

#include "absl/strings/str_format.h"

namespace fs = std::filesystem;

ChunkserverServiceImpl::ChunkserverServiceImpl(const std::string &data_dir)
    : data_root(data_dir) {
  // Create the data directory if it doesn't exist.
  fs::create_directories(data_root);
}

std::string ChunkserverServiceImpl::GetChunkFilename(uint64_t chunk_handle) {
  // Chunks are stored in files named after their handle (in hex).
  return (fs::path(data_root) / absl::StrFormat("%016x", chunk_handle))
      .string();
}

// Read a whole chunk from the local filesystem
ChunkserverServiceImpl::Status
ChunkserverServiceImpl::ReadChunk(ServerContext *context,
                                  const ReadChunkRequest *request,
                                  ReadChunkResponse *response) {
  std::shared_lock lock(chunk_mutex);
  std::string chunk_filename = GetChunkFilename(request->chunk_handle());

  if (!fs::exists(chunk_filename)) {
    return Status(grpc::StatusCode::NOT_FOUND, "Chunk not found.");
  }

  std::ifstream chunk_file(chunk_filename, std::ios::binary);
  if (!chunk_file) {
    return Status(grpc::StatusCode::INTERNAL,
                  "Failed to open chunk file for reading.");
  }

  // Read the entire file into the response.
  std::stringstream buffer;
  buffer << chunk_file.rdbuf();
  response->set_data(buffer.str());

  return Status::OK;
}

// Write a whole chunk to the local filesystem, overwriting any existing data.
ChunkserverServiceImpl::Status
ChunkserverServiceImpl::WriteChunk(ServerContext *context,
                                   const WriteChunkRequest *request,
                                   WriteChunkResponse *response) {
  std::unique_lock lock(chunk_mutex);
  std::string chunk_filename = GetChunkFilename(request->chunk_handle());

  // Open file in binary mode, truncating it if it exists.
  std::ofstream chunk_file(chunk_filename, std::ios::binary | std::ios::trunc);
  if (!chunk_file) {
    return Status(grpc::StatusCode::INTERNAL,
                  "Failed to open chunk file for writing.");
  }

  chunk_file.write(request->data().c_str(), request->data().length());

  if (chunk_file.bad()) {
    return Status(grpc::StatusCode::INTERNAL,
                  "Failed to write data to chunk file.");
  }

  response->set_bytes_written(request->data().length());

  return Status::OK;
}


// Add after existing WriteChunk implementation

ChunkserverServiceImpl::Status ChunkserverServiceImpl::PrepareWrite(
    ServerContext *context,
    const PrepareWriteRequest *request,
    PrepareWriteResponse *response) {
    
    uint64_t chunk_handle = request->chunk_handle();
    uint64_t write_sequence = request->write_sequence();
    uint64_t lease_version = request->lease_version();
    const std::string& data = request->data();
    
    // TODO: Validate lease version (we'll implement this after lease renewal)
    // For now, accept all writes
    
    std::unique_lock lock(pending_writes_mutex);
    
    // Check sequence number (writes must be in order)
    {
        std::unique_lock seq_lock(sequences_mutex);
        uint64_t expected_sequence = chunk_write_sequences[chunk_handle];
        
        if (write_sequence < expected_sequence) {
            response->set_success(false);
            response->set_error_message("Write sequence too old");
            return Status::OK;
        }
        
        if (write_sequence > expected_sequence) {
            // Store as pending write (not in order yet)
            PendingWrite& pending = pending_writes[chunk_handle];
            pending.data = data;
            pending.sequence = write_sequence;
            pending.prepared = true;
            
            response->set_success(true);
            std::cout << "[CHUNKSERVER] Prepared write sequence " << write_sequence 
                      << " for chunk " << chunk_handle << std::endl;
            return Status::OK;
        }
        
        // Sequence matches expected - prepare immediately
        PendingWrite& pending = pending_writes[chunk_handle];
        pending.data = data;
        pending.sequence = write_sequence;
        pending.prepared = true;
    }
    
    response->set_success(true);
    std::cout << "[CHUNKSERVER] Prepared write sequence " << write_sequence 
              << " for chunk " << chunk_handle << std::endl;
    
    return Status::OK;
}

ChunkserverServiceImpl::Status ChunkserverServiceImpl::CommitWrite(
    ServerContext *context,
    const CommitWriteRequest *request,
    CommitWriteResponse *response) {
    
    uint64_t chunk_handle = request->chunk_handle();
    uint64_t write_sequence = request->write_sequence();
    uint64_t lease_version = request->lease_version();
    
    std::unique_lock lock(pending_writes_mutex);
    
    // Find pending write
    auto it = pending_writes.find(chunk_handle);
    if (it == pending_writes.end() || !it->second.prepared) {
        response->set_success(false);
        response->set_error_message("No prepared write found");
        return Status::OK;
    }
    
    if (it->second.sequence != write_sequence) {
        response->set_success(false);
        response->set_error_message("Sequence number mismatch");
        return Status::OK;
    }
    
    // Actually write the data to disk
    std::string chunk_filename = GetChunkFilename(chunk_handle);
    std::ofstream chunk_file(chunk_filename, std::ios::binary | std::ios::trunc);
    if (!chunk_file) {
        response->set_success(false);
        response->set_error_message("Failed to open chunk file");
        return Status::OK;
    }
    
    chunk_file.write(it->second.data.c_str(), it->second.data.length());
    if (chunk_file.bad()) {
        response->set_success(false);
        response->set_error_message("Failed to write data");
        return Status::OK;
    }
    
    // Update sequence number
    {
        std::unique_lock seq_lock(sequences_mutex);
        chunk_write_sequences[chunk_handle] = write_sequence + 1;
    }
    
    // Remove from pending writes
    pending_writes.erase(it);
    
    response->set_success(true);
    std::cout << "[CHUNKSERVER] Committed write sequence " << write_sequence 
              << " for chunk " << chunk_handle << std::endl;
    
    return Status::OK;
}

ChunkserverServiceImpl::Status ChunkserverServiceImpl::GetChunkSize(
    ServerContext *context, const GetChunkSizeRequest *request,
    GetChunkSizeResponse *response) {
  std::shared_lock lock(chunk_mutex);
  std::string chunk_filename = GetChunkFilename(request->chunk_handle());

  if (!fs::exists(chunk_filename)) {
    return Status(grpc::StatusCode::NOT_FOUND, "Chunk not found.");
  }

  std::error_code ec;
  uint64_t file_size = fs::file_size(chunk_filename, ec);

  if (ec) {
    return Status(grpc::StatusCode::INTERNAL,
                  "Failed to get size of chunk file.");
  }

  response->set_size_bytes(file_size);
  return Status::OK;
}
