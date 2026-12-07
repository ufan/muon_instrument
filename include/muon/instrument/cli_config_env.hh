#pragma once

#include <cstdlib>
#include <string>
#include <string_view>

#include <CLI/CLI.hpp>

namespace muon::instrument {

/// Registers a CLI11 config-file option while honoring an environment variable before parse(),
/// working around CLI11 evaluating _process_config_file() before _process_env().
inline void ConfigureCliConfigFile(CLI::App& app,
                                   const std::string& flag,
                                   const char* env_name,
                                   const std::string& description,
                                   int argc,
                                   char** argv) {
  const char* env_val = (env_name != nullptr) ? std::getenv(env_name) : nullptr;
  const bool has_env = (env_val != nullptr && env_val[0] != '\0');
  bool has_help = false;
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg(argv[i]);
    if (arg == "-h" || arg == "--help") {
      has_help = true;
      break;
    }
  }
  auto* opt = app.set_config(flag, has_env ? env_val : "", description, has_env && !has_help);
  if (env_name != nullptr && env_name[0] != '\0') {
    opt->envname(env_name);
  }
}

}  // namespace muon::instrument
