#pragma once

#include <cctype>
#include <filesystem>
#include <string>

#include "muon/conditions/v3/store.hh"

namespace muon::instrument {

struct ResolvedConditionsPaths {
  std::string store_dir{};
  std::string db_file{};
};

// Resolves a `--conditions-db` CLI or config argument seamlessly whether passed as a
// store directory (`/path/to/dir`, `/path/to/new_dir`), an explicit SQLite DB filename
// (`/path/to/dir/conditions.db`, `/path/to/custom.sqlite`, `/path/to/custom.sqlite3`),
// or an extensionless pre-initialized SQLite regular file (`TD-QUAL-21`).
[[nodiscard]] inline ResolvedConditionsPaths ResolveConditionsStoreDirAndDbFile(
    const std::string& raw_path) {
  ResolvedConditionsPaths out{};
  if (raw_path.empty()) {
    return out;
  }
  namespace fs = std::filesystem;
  const bool trailing_sep = (raw_path.back() == '/' || raw_path.back() == '\\');
  std::string trimmed = raw_path;
  while (trimmed.size() > 1U && (trimmed.back() == '/' || trimmed.back() == '\\')) {
    trimmed.pop_back();
  }
  const fs::path p(trimmed);
  std::error_code ec;
  std::string ext = p.extension().string();
  for (char& ch : ext) {
    ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
  }
  const bool has_db_ext = (ext == ".db" || ext == ".sqlite" || ext == ".sqlite3");
  if (!trailing_sep &&
      (fs::is_regular_file(p, ec) || (!fs::is_directory(p, ec) && has_db_ext))) {
    out.db_file = muon::conditions::v3::ResolveConditionsDbFilePath(p.string(), false);
    out.store_dir = p.parent_path().empty() ? std::string{"."} : p.parent_path().string();
  } else {
    out.store_dir = p.string();
    out.db_file = muon::conditions::v3::ResolveConditionsDbFilePath(p.string() + "/", false);
  }
  return out;
}

}  // namespace muon::instrument
