#pragma once

#include <fuse.h>
#include <memory>
#include <string>

#include <grpcpp/grpcpp.h>
#include "grpcfs.grpc.pb.h"

const size_t CHUNK_SIZE = 4096; // 4KB chunks for easier testing

class FuseClient {
public:
    // Constructor that takes a gRPC channel and creates the stub.
    FuseClient(std::shared_ptr<grpc::Channel> channel);

    // FUSE operations implemented as class methods.
    int getattr(const char *path, struct stat *stbuf, struct fuse_file_info *fi);
    int readdir(const char *path, void *buf, fuse_fill_dir_t filler, off_t offset, struct fuse_file_info *fi, enum fuse_readdir_flags flags);
    int create(const char* path, mode_t mode, struct fuse_file_info* fi);
    int open(const char* path, struct fuse_file_info* fi);
    int mkdir(const char* path, mode_t mode);
    int utimens(const char* path, const struct timespec tv[2], struct fuse_file_info *fi);
    int read(const char* path, char* buf, size_t size, off_t offset, struct fuse_file_info* fi);
    int write(const char* path, const char* buf, size_t size, off_t offset, struct fuse_file_info* fi);
    int release(const char* path, struct fuse_file_info* fi);
    int truncate(const char* path, off_t size, struct fuse_file_info *fi);

public:
    // Static C-style callbacks that FUSE will call.
    // These functions will retrieve the FuseClient instance and call the
    // corresponding instance method.
    static int getattr_callback(const char *path, struct stat *stbuf, struct fuse_file_info *fi);
    static int readdir_callback(const char *path, void *buf, fuse_fill_dir_t filler, off_t offset, struct fuse_file_info *fi, enum fuse_readdir_flags flags);
    static int create_callback(const char* path, mode_t mode, struct fuse_file_info* fi);
    static int open_callback(const char* path, struct fuse_file_info* fi);
    static int mkdir_callback(const char* path, mode_t mode);
    static int utimens_callback(const char* path, const struct timespec tv[2], struct fuse_file_info *fi);
    static int read_callback(const char* path, char* buf, size_t size, off_t offset, struct fuse_file_info* fi);
    static int write_callback(const char* path, const char* buf, size_t size, off_t offset, struct fuse_file_info* fi);
    static int release_callback(const char* path, struct fuse_file_info* fi);
    static int truncate_callback(const char* path, off_t size, struct fuse_file_info *fi);

private:
    // Helper to get the instance from FUSE's private_data.
    static FuseClient *getInstance();

    // The `get_chunk_location` method retrieves the location of a file chunk from the master server.
    bool get_chunk_location(const std::string &filename, int64_t chunk_index, grpcfs::ChunkOperation operation);

    // Helper to get a gRPC stub for a given chunkserver address.
    std::unique_ptr<grpcfs::Chunkserver::Stub> create_chunkserver_stub(const std::string& address);


    // gRPC stub for communicating with the Master server.
    std::unique_ptr<grpcfs::Master::Stub> stub_;
};
