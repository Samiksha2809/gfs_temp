#define FUSE_USE_VERSION 31

#include "fuse_client.hpp"

#include <iostream>
#include <string>
#include <vector>
#include <cerrno>
#include <cstring>

using grpc::ClientContext;
using grpc::Status;

// Constructor implementation
FuseClient::FuseClient(std::shared_ptr<grpc::Channel> channel)
    : stub_(grpcfs::Master::NewStub(channel)) {}

// Helper to get the instance from FUSE's private_data
FuseClient *FuseClient::getInstance() {
    return static_cast<FuseClient *>(fuse_get_context()->private_data);
}

// FUSE method implementations
int FuseClient::getattr(const char *path, struct stat *stbuf, struct fuse_file_info *fi) {
    (void)fi; // Unused
    std::cout << "[getattr] Called for path: " << path << std::endl;

    memset(stbuf, 0, sizeof(struct stat));

    grpcfs::GetFileInfoRequest request;
    request.set_filename(path);

    grpcfs::GetFileInfoResponse reply;
    ClientContext context;

    Status status = stub_->GetFileInfo(&context, request, &reply);

    if (status.ok()) {
        if (reply.type() == grpcfs::FileType::DIRECTORY) {
            stbuf->st_mode = S_IFDIR | 0755;
            stbuf->st_nlink = 2; // . and ..
        } else { // FILE
            stbuf->st_mode = S_IFREG | 0444;
            stbuf->st_nlink = 1;
            stbuf->st_size = reply.size_bytes();
        }
        return 0;
    } else if (status.error_code() == grpc::StatusCode::NOT_FOUND) {
        return -ENOENT; // No such file or directory
    } else {
        std::cerr << "[getattr] RPC failed: " << status.error_code() << ": "
                  << status.error_message() << std::endl;
        return -EIO; // Input/output error
    }
}

int FuseClient::readdir(const char *path, void *buf, fuse_fill_dir_t filler, off_t offset,
                        struct fuse_file_info *fi, enum fuse_readdir_flags flags) {
    (void)offset; // Unused
    (void)fi;     // Unused
    (void)flags;  // Unused
    std::cout << "[readdir] Called for path: " << path << std::endl;


    // Add standard directory entries
    filler(buf, ".", NULL, 0, (enum fuse_fill_dir_flags)0);
    filler(buf, "..", NULL, 0, (enum fuse_fill_dir_flags)0);

    // Call the ListFiles RPC
    grpcfs::ListFilesRequest request;
    request.set_path(path);

    grpcfs::ListFilesResponse reply;
    ClientContext context;

    Status status = stub_->ListFiles(&context, request, &reply);

    if (status.ok()) {
        for (const auto &filename : reply.filenames()) {
            filler(buf, filename.c_str(), NULL, 0, (enum fuse_fill_dir_flags)0);
        }
        return 0;
    } else {
        std::cout << "[readdir] RPC failed: " << status.error_code() << ": "
                  << status.error_message() << std::endl;
        return -EIO; // Input/output error
    }
}

int FuseClient::create(const char* path, mode_t mode, struct fuse_file_info* fi) {
    (void)mode; // Unused
    (void)fi;   // Unused
    std::cout << "[create] Called for path: " << path << std::endl;

    grpcfs::CreateFileRequest request;
    request.set_filename(path);

    grpcfs::CreateFileResponse reply;
    ClientContext context;

    Status status = stub_->CreateFile(&context, request, &reply);

    if (status.ok() && reply.success()) {
        return 0;
    } else if (!status.ok()) {
        std::cerr << "[create] RPC failed: " << status.error_code() << ": "
                  << status.error_message() << std::endl;
        return -EIO;
    } else {
        std::cerr << "[create] Server failed to create file." << std::endl;
        return -EIO;
    }
}

// Fixes the error writing after creating a file using touch:
int FuseClient::open(const char* path, struct fuse_file_info* fi) {
    std::cout << "[open] Called for path: " << path << std::endl;

    // open() should just verify the file exists
    // Chunk allocation will happen lazily during read/write operations
    grpcfs::GetFileInfoRequest request;
    request.set_filename(path);

    grpcfs::GetFileInfoResponse reply;
    ClientContext context;

    Status status = stub_->GetFileInfo(&context, request, &reply);

    if (status.ok()) {
        // File exists, allow the open
        return 0;
    } else if (status.error_code() == grpc::StatusCode::NOT_FOUND) {
        return -ENOENT; // File not found
    } else {
        std::cerr << "[open] GetFileInfo RPC failed: " << status.error_code() << ": "
                  << status.error_message() << std::endl;
        return -EIO;
    }
}

bool FuseClient::get_chunk_location(const std::string &filename, int64_t chunk_index, grpcfs::ChunkOperation operation) {
    grpcfs::GetChunkLocationRequest request;
    request.set_filename(filename);
    request.set_chunk_index(chunk_index);
    request.set_operation(operation);

    grpcfs::GetChunkLocationResponse reply;
    ClientContext context;

    grpc::Status status = stub_->GetChunkLocation(&context, request, &reply);

    if (status.ok()) {
        std::cout << "Successfully got chunk location for " 
                  << (operation == grpcfs::ChunkOperation::READ ? "read" : "write")
                  << " operation:" << std::endl;
        std::cout << "Chunk handle: " << reply.chunk_handle() << std::endl;
        if (!reply.chunkserver_locations().empty()) {
            std::cout << "Chunk locations: " << std::endl;
            for (const auto& location : reply.chunkserver_locations()) {
                std::cout << "  " << location << std::endl;
            }
        } else {
            std::cout << "No chunk locations available" << std::endl;
        }
        return true;
    } else {
        std::cerr << "[get_chunk_location] RPC failed: " << status.error_code() << ": "
                  << status.error_message() << std::endl;
        return false;
    }
}

std::unique_ptr<grpcfs::Chunkserver::Stub> FuseClient::create_chunkserver_stub(const std::string& address) {
    auto channel = grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
    return grpcfs::Chunkserver::NewStub(channel);
}



// Static callback implementations
int FuseClient::getattr_callback(const char *path, struct stat *stbuf, struct fuse_file_info *fi) {
    return getInstance()->getattr(path, stbuf, fi);
}

int FuseClient::readdir_callback(const char *path, void *buf, fuse_fill_dir_t filler, off_t offset,
                               struct fuse_file_info *fi, enum fuse_readdir_flags flags) {
    return getInstance()->readdir(path, buf, filler, offset, fi, flags);
}

int FuseClient::create_callback(const char* path, mode_t mode, struct fuse_file_info* fi) {
    return getInstance()->create(path, mode, fi);
}

int FuseClient::open_callback(const char* path, struct fuse_file_info* fi) {
    return getInstance()->open(path, fi);
}

int FuseClient::mkdir(const char* path, mode_t mode) {
    (void)mode; // Unused
    std::cout << "[mkdir] Called for path: " << path << std::endl;

    grpcfs::CreateDirectoryRequest request;
    request.set_path(path);

    grpcfs::CreateDirectoryResponse reply;
    ClientContext context;

    Status status = stub_->CreateDirectory(&context, request, &reply);

    if (status.ok() && reply.success()) {
        return 0;
    } else if (!status.ok()) {
        std::cerr << "[mkdir] RPC failed: " << status.error_code() << ": "
                  << status.error_message() << std::endl;
        return -EIO;
    } else {
        std::cerr << "[mkdir] Server failed to create directory." << std::endl;
        return -EIO;
    }
}

int FuseClient::mkdir_callback(const char* path, mode_t mode) {
    return getInstance()->mkdir(path, mode);
}

int FuseClient::utimens(const char* path, const struct timespec tv[2], struct fuse_file_info *fi) {
    (void)fi; // Unused
    std::cout << "[utimens] Called for path: " << path << std::endl;

    grpcfs::UtimensRequest request;
    request.set_path(path);

    auto atime = new grpcfs::Timestamp();
    atime->set_seconds(tv[0].tv_sec);
    atime->set_nanos(tv[0].tv_nsec);
    request.set_allocated_atime(atime);

    auto mtime = new grpcfs::Timestamp();
    mtime->set_seconds(tv[1].tv_sec);
    mtime->set_nanos(tv[1].tv_nsec);
    request.set_allocated_mtime(mtime);

    grpcfs::UtimensResponse reply;
    ClientContext context;

    Status status = stub_->Utimens(&context, request, &reply);

    if (status.ok() && reply.success()) {
        return 0;
    } else if (status.error_code() == grpc::StatusCode::NOT_FOUND) {
        return -ENOENT;
    } else if (!status.ok()) {
        std::cerr << "[utimens] RPC failed: " << status.error_code() << ": "
                  << status.error_message() << std::endl;
        return -EIO;
    } else {
        std::cerr << "[utimens] Server failed to update timestamps." << std::endl;
        return -EIO;
    }
}

int FuseClient::utimens_callback(const char* path, const struct timespec tv[2], struct fuse_file_info *fi) {
    return getInstance()->utimens(path, tv, fi);
}

int FuseClient::read(const char* path, char* buf, size_t size, off_t offset, struct fuse_file_info* fi) {
    (void)fi;
    std::cout << "[read] Called for path: " << path << ", size: " << size << ", offset: " << offset << std::endl;

    size_t bytes_read = 0;
    while (bytes_read < size) {
        off_t chunk_index = (offset + bytes_read) / CHUNK_SIZE;
        off_t offset_in_chunk = (offset + bytes_read) % CHUNK_SIZE;

        grpcfs::GetChunkLocationRequest loc_request;
        loc_request.set_filename(path);
        loc_request.set_chunk_index(chunk_index);
        loc_request.set_operation(grpcfs::ChunkOperation::READ);

        grpcfs::GetChunkLocationResponse loc_reply;
        ClientContext loc_context;
        Status loc_status = stub_->GetChunkLocation(&loc_context, loc_request, &loc_reply);

        if (!loc_status.ok()) {
            if (loc_status.error_code() == grpc::StatusCode::OUT_OF_RANGE) {
                // We've read past the end of the file
                break;
            }
            std::cerr << "[read] GetChunkLocation RPC failed: " << loc_status.error_message() << std::endl;
            return -EIO;
        }

        if (loc_reply.chunkserver_locations().empty()) {
            std::cerr << "[read] No chunkserver locations found for chunk." << std::endl;
            return -EIO;
        }
        std::string chunkserver_address = loc_reply.chunkserver_locations(0);
        auto chunk_stub = create_chunkserver_stub(chunkserver_address);

        grpcfs::ReadChunkRequest read_request;
        read_request.set_chunk_handle(loc_reply.chunk_handle());
        
        grpcfs::ReadChunkResponse read_reply;
        ClientContext read_context;
        Status read_status = chunk_stub->ReadChunk(&read_context, read_request, &read_reply);

        if (!read_status.ok()) {
            // If the chunk doesn't exist on the chunkserver, it means it's a sparse file, return zeros
            if (read_status.error_code() == grpc::StatusCode::NOT_FOUND) {
                size_t to_read = std::min(size - bytes_read, CHUNK_SIZE - offset_in_chunk);
                memset(buf + bytes_read, 0, to_read);
                bytes_read += to_read;
                continue;
            }
            std::cerr << "[read] ReadChunk RPC failed: " << read_status.error_message() << std::endl;
            return -EIO;
        }

        size_t to_read = std::min(size - bytes_read, read_reply.data().length() - offset_in_chunk);
        if (to_read <= 0) {
            break; // No more data to read
        }
        memcpy(buf + bytes_read, read_reply.data().c_str() + offset_in_chunk, to_read);
        bytes_read += to_read;
    }

    return bytes_read;
}

int FuseClient::write(const char* path, const char* buf, size_t size, off_t offset, struct fuse_file_info* fi) {
    (void)fi;
    std::cout << "[write] Called for path: " << path << ", size: " << size << ", offset: " << offset << std::endl;

    size_t bytes_written = 0;
    while (bytes_written < size) {
        off_t chunk_index = (offset + bytes_written) / CHUNK_SIZE;
        off_t offset_in_chunk = (offset + bytes_written) % CHUNK_SIZE;

        // Step 1: Get chunk location from master (with lease info)
        grpcfs::GetChunkLocationRequest loc_request;
        loc_request.set_filename(path);
        loc_request.set_chunk_index(chunk_index);
        loc_request.set_operation(grpcfs::ChunkOperation::WRITE);

        grpcfs::GetChunkLocationResponse loc_reply;
        ClientContext loc_context;
        Status loc_status = stub_->GetChunkLocation(&loc_context, loc_request, &loc_reply);

        if (!loc_status.ok()) {
            std::cerr << "[write] GetChunkLocation RPC failed: " << loc_status.error_message() << std::endl;
            return -EIO;
        }

        if (loc_reply.chunkserver_locations().empty()) {
            std::cerr << "[write] No chunkserver locations found for chunk." << std::endl;
            return -EIO;
        }

        // NEW: Get primary and all replicas
        std::string primary_address = loc_reply.primary_chunkserver();
        uint64_t lease_version = loc_reply.lease_version();
        uint64_t chunk_handle = loc_reply.chunk_handle();
        
        // Check lease expiry (re-request if expiring soon)
        auto now = std::chrono::system_clock::now();
        auto expiry_time = std::chrono::system_clock::time_point(
            std::chrono::seconds(loc_reply.lease_expiry_seconds()));
        
        if (expiry_time < now + std::chrono::seconds(10)) {
            // Lease expiring soon, we could re-request, but for now just warn
            std::cerr << "[write] Warning: Lease expiring soon" << std::endl;
        }

        // Step 2: Read existing chunk data (if partial write)
        std::string chunk_data;
        size_t write_size = std::min(size - bytes_written, CHUNK_SIZE - offset_in_chunk);

        if (offset_in_chunk != 0 || write_size != CHUNK_SIZE) {
            // Read from any replica (use first one)
            std::string read_address = loc_reply.chunkserver_locations(0);
            auto read_stub = create_chunkserver_stub(read_address);
            
            grpcfs::ReadChunkRequest read_request;
            read_request.set_chunk_handle(chunk_handle);
            
            grpcfs::ReadChunkResponse read_reply;
            ClientContext read_context;
            Status read_status = read_stub->ReadChunk(&read_context, read_request, &read_reply);

            if (read_status.ok()) {
                chunk_data = read_reply.data();
            } else if (read_status.error_code() != grpc::StatusCode::NOT_FOUND) {
                std::cerr << "[write] ReadChunk RPC failed: " << read_status.error_message() << std::endl;
                return -EIO;
            }
        }

        // Step 3: Prepare the data to write
        chunk_data.resize(std::max(chunk_data.length(), offset_in_chunk + write_size), '\0');
        memcpy(&chunk_data[offset_in_chunk], buf + bytes_written, write_size);

        // Step 4: Connect to primary chunkserver
        auto primary_stub = create_chunkserver_stub(primary_address);

        // NEW: Use PrepareWrite/CommitWrite protocol
        // For now, we'll generate a simple sequence number (in production, primary should assign this)
        static uint64_t client_write_sequence = 1;
        uint64_t write_sequence = client_write_sequence++;

        // Step 4a: Primary prepares write on all replicas
        grpcfs::PrepareWriteRequest prepare_request;
        prepare_request.set_chunk_handle(chunk_handle);
        prepare_request.set_data(chunk_data);
        prepare_request.set_write_sequence(write_sequence);
        prepare_request.set_lease_version(lease_version);

        grpcfs::PrepareWriteResponse prepare_reply;
        ClientContext prepare_context;
        
        // Primary coordinates: sends PrepareWrite to all replicas (including itself)
        // For simplicity, we'll have primary handle this internally
        // In full GFS, primary would contact secondaries itself
        
        // For now: Primary handles the coordination
        // We could add a WriteCoordinated RPC that does this, or
        // the primary can internally handle PrepareWrite for all replicas
        
        // Simplified: Just send prepare to primary, primary coordinates
        Status prepare_status = primary_stub->PrepareWrite(&prepare_context, prepare_request, &prepare_reply);

        if (!prepare_status.ok() || !prepare_reply.success()) {
            std::cerr << "[write] PrepareWrite failed: " << 
                (prepare_status.ok() ? prepare_reply.error_message() : prepare_status.error_message()) << std::endl;
            return -EIO;
        }

        // Step 4b: Commit the write
        grpcfs::CommitWriteRequest commit_request;
        commit_request.set_chunk_handle(chunk_handle);
        commit_request.set_write_sequence(write_sequence);
        commit_request.set_lease_version(lease_version);

        grpcfs::CommitWriteResponse commit_reply;
        ClientContext commit_context;
        Status commit_status = primary_stub->CommitWrite(&commit_context, commit_request, &commit_reply);

        if (!commit_status.ok() || !commit_reply.success()) {
            std::cerr << "[write] CommitWrite failed: " << 
                (commit_status.ok() ? commit_reply.error_message() : commit_status.error_message()) << std::endl;
            return -EIO;
        }

        bytes_written += write_size;
    }

    return bytes_written;
}

int FuseClient::release(const char* path, struct fuse_file_info* fi) {
    (void)path;
    (void)fi;
    // No-op for now
    return 0;
}

int FuseClient::truncate(const char* path, off_t size, struct fuse_file_info *fi) {
    (void)fi;
    std::cout << "[truncate] Called for path: " << path << ", size: " << size << std::endl;
    // TODO: Implement truncate
    return 0;
}

int FuseClient::read_callback(const char* path, char* buf, size_t size, off_t offset, struct fuse_file_info* fi) {
    return getInstance()->read(path, buf, size, offset, fi);
}

int FuseClient::write_callback(const char* path, const char* buf, size_t size, off_t offset, struct fuse_file_info* fi) {
    return getInstance()->write(path, buf, size, offset, fi);
}

int FuseClient::release_callback(const char* path, struct fuse_file_info* fi) {
    return getInstance()->release(path, fi);
}

int FuseClient::truncate_callback(const char* path, off_t size, struct fuse_file_info *fi) {
    return getInstance()->truncate(path, size, fi);
}
