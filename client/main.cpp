#define FUSE_USE_VERSION 31

#include <grpcpp/grpcpp.h>
#include <memory>
#include <string>
#include <vector>
#include <cstring>

#include "absl/flags/flag.h"
#include "absl/flags/parse.h"

#include "fuse_client.hpp"

// Define the command-line flag for the server address.
ABSL_FLAG(std::string, target, "localhost:50051", "Server address");

// Define a dummy flag for -f to allow absl::ParseCommandLine to not fail on it.
ABSL_FLAG(bool, f, false, "Run in foreground (for FUSE)");

int main(int argc, char **argv) {
    // Parse the full command line with Abseil. This will extract the --target
    // value and also gracefully handle the -f flag we defined.
    absl::ParseCommandLine(argc, argv);

    // Get the server address from the flags.
    std::string target_str = absl::GetFlag(FLAGS_target);

    // Manually filter the arguments to create a clean set for fuse_main.
    // fuse_main should not see any --target arguments.
    std::vector<char*> fuse_argv;
    fuse_argv.push_back(argv[0]); // The program name is always the first argument.

    for (int i = 1; i < argc; ++i) {
        // Add the argument to the FUSE list *unless* it is --target or its value.
        if (strncmp(argv[i], "--target", 8) != 0) {
            fuse_argv.push_back(argv[i]);
        }
    }
    int fuse_argc = fuse_argv.size();

    // Create a gRPC channel to the master server.
    auto channel = grpc::CreateChannel(target_str, grpc::InsecureChannelCredentials());

    // Instantiate our filesystem implementation.
    FuseClient fs(channel);

    // Define the FUSE operations.
    struct fuse_operations operations = {};
    operations.getattr = FuseClient::getattr_callback;
    operations.readdir = FuseClient::readdir_callback;
    operations.create  = FuseClient::create_callback;
    operations.open    = FuseClient::open_callback;
    operations.mkdir   = FuseClient::mkdir_callback;
    operations.utimens = FuseClient::utimens_callback;
    operations.read    = FuseClient::read_callback;
    operations.write   = FuseClient::write_callback;
    operations.release = FuseClient::release_callback;
    operations.truncate = FuseClient::truncate_callback;

    fuse_argv.push_back(const_cast<char*>("-f"));
    fuse_argc++;


    // Call fuse_main with the filtered arguments.
    return fuse_main(fuse_argc, fuse_argv.data(), &operations, &fs);
}