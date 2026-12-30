#include "muon/instrument/station_topology.hh"

#include <algorithm>
#include <filesystem>
#include <iostream>
#include <string>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <toml.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::instrument {

namespace {

bool ParseSlotNode(const toml::node* node,
                   const std::string& name,
                   DomainEndpointSlot& slot,
                   std::string& error_out) {
  if (node == nullptr) {
    return true;
  }
  if (const auto* s = node->as_string()) {
    DomainPresence p = DomainPresence::kDisabled;
    if (!ParseDomainPresence(s->get(), p)) {
      error_out = "invalid presence string for domain '" + name + "': " + s->get();
      return false;
    }
    slot.presence = p;
    return true;
  }
  const auto* tbl = node->as_table();
  if (tbl == nullptr) {
    error_out = "domain entry '" + name + "' must be a table or presence string";
    return false;
  }
  if (const auto* ps = (*tbl)["presence"].as_string()) {
    DomainPresence p = DomainPresence::kDisabled;
    if (!ParseDomainPresence(ps->get(), p)) {
      error_out = "invalid presence for domain '" + name + "': " + ps->get();
      return false;
    }
    slot.presence = p;
  } else if (const auto* en = (*tbl)["enabled"].as_boolean()) {
    slot.presence = en->get() ? DomainPresence::kOptional : DomainPresence::kDisabled;
  }
  if (const auto* u = (*tbl)["url"].as_string()) {
    slot.url = u->get();
  }
  if (const auto* ce = (*tbl)["control_endpoint"].as_string()) {
    slot.rpc_endpoint = ce->get();
    if (slot.url.empty()) {
      slot.url = ce->get();
    }
  } else if (const auto* re = (*tbl)["rpc_endpoint"].as_string()) {
    slot.rpc_endpoint = re->get();
    if (slot.url.empty()) {
      slot.url = re->get();
    }
  }
  if (const auto* se = (*tbl)["state_endpoint"].as_string()) {
    slot.state_endpoint = se->get();
  }
  if (const auto* f = (*tbl)["max_age_s"].as_floating_point()) {
    slot.max_age_s = f->get();
  } else if (const auto* i = (*tbl)["max_age_s"].as_integer()) {
    slot.max_age_s = static_cast<double>(i->get());
  }
  if (const auto* f = (*tbl)["stale_warn_s"].as_floating_point()) {
    slot.stale_warn_s = f->get();
  } else if (const auto* i = (*tbl)["stale_warn_s"].as_integer()) {
    slot.stale_warn_s = static_cast<double>(i->get());
  }
  if (tbl->contains("stale_warn_s") && slot.stale_warn_s <= 0.0) {
    error_out = "domains." + name + ".stale_warn_s must be > 0";
    return false;
  }
  if (const auto* f = (*tbl)["stale_interlock_s"].as_floating_point()) {
    slot.stale_interlock_s = f->get();
  } else if (const auto* i = (*tbl)["stale_interlock_s"].as_integer()) {
    slot.stale_interlock_s = static_cast<double>(i->get());
  }
  if (tbl->contains("stale_interlock_s") && slot.stale_interlock_s <= 0.0) {
    error_out = "domains." + name + ".stale_interlock_s must be > 0";
    return false;
  }
  if (slot.stale_warn_s > 0.0 && slot.stale_interlock_s > 0.0 &&
      slot.stale_interlock_s < slot.stale_warn_s) {
    error_out = "domains." + name + ".stale_interlock_s must be >= stale_warn_s";
    return false;
  }
  return true;
}

double ReadDoubleOr(const toml::table& tbl, std::string_view key, double fallback) {
  if (const auto* f = tbl[key].as_floating_point()) {
    return f->get();
  }
  if (const auto* i = tbl[key].as_integer()) {
    return static_cast<double>(i->get());
  }
  return fallback;
}

}  // namespace

const char* ToString(DomainPresence p) noexcept {
  switch (p) {
    case DomainPresence::kDisabled: return "disabled";
    case DomainPresence::kOptional: return "optional";
    case DomainPresence::kRequired: return "required";
  }
  return "disabled";
}

bool ParseDomainPresence(std::string_view s, DomainPresence& out) noexcept {
  if (s == "disabled" || s == "off" || s == "none") {
    out = DomainPresence::kDisabled;
    return true;
  }
  if (s == "optional") {
    out = DomainPresence::kOptional;
    return true;
  }
  if (s == "required") {
    out = DomainPresence::kRequired;
    return true;
  }
  return false;
}

const DomainEndpointSlot* StationTopology::FindSlot(
    std::string_view domain_instance) const noexcept {
  if (domain_instance == "daq") return &daq;
  if (domain_instance == "dqm") return &dqm;
  if (domain_instance == "regimed" || domain_instance == "regime") return &regimed;
  if (domain_instance == "lv") return &lv;
  if (domain_instance == "hv") return &hv;
  if (domain_instance == "gas") return &gas;
  if (domain_instance == "env/internal" || domain_instance == "env") return &env_internal;
  if (domain_instance == "env/external") return &env_external;
  if (domain_instance == "vibration/internal" || domain_instance == "vibration") {
    return &vibration_internal;
  }
  if (domain_instance == "vibration/external") return &vibration_external;
  if (domain_instance == "pose") return &pose;
  const auto it = extra_domains.find(std::string(domain_instance));
  return (it != extra_domains.end()) ? &it->second : nullptr;
}

std::vector<std::string> StationTopology::EnabledSlowControlDomains() const {
  std::vector<std::string> out;
  const std::pair<const char*, const DomainEndpointSlot*> kPrimary[] = {
      {"lv", &lv},
      {"hv", &hv},
      {"gas", &gas},
      {"env/internal", &env_internal},
      {"env/external", &env_external},
      {"vibration/internal", &vibration_internal},
      {"vibration/external", &vibration_external},
      {"pose", &pose},
  };
  for (const auto& [name, slot] : kPrimary) {
    if (slot->presence != DomainPresence::kDisabled) {
      out.emplace_back(name);
    }
  }
  for (const auto& [name, slot] : extra_domains) {
    if (slot.presence != DomainPresence::kDisabled) {
      out.push_back(name);
    }
  }
  return out;
}

bool LoadStationTopologyFromTomlFile(const std::string& path,
                                     StationTopology& out,
                                     std::string& error_out) {
  try {
    const toml::table root = toml::parse_file(path);
    StationTopology topo{};

    if (const auto* sv = root["schema_version"].as_integer()) {
      topo.schema_version = static_cast<int>(sv->get());
    }
    if (const auto* mid = root["machine_id"].as_string()) {
      topo.machine_id = mid->get();
    }
    if (root.get("site") != nullptr || root.get("site_origin_id") != nullptr) {
      error_out =
          "legacy [site] / site_origin_id is forbidden in station_topology.toml (OD-05); "
          "migrate site pose into station.extrinsics in v3 conditions";
      return false;
    }
    if (const auto* hre = root["history_rpc_endpoint"].as_string()) {
      topo.history_rpc_endpoint = hre->get();
    }
    if (const auto* tce = root["telem_control_endpoint"].as_string()) {
      topo.history_rpc_endpoint = tce->get();
    }
    if (const auto* telem_tbl = root["telemetry"].as_table()) {
      if (const auto* ce = (*telem_tbl)["control_endpoint"].as_string()) {
        topo.history_rpc_endpoint = ce->get();
      } else if (const auto* hre = (*telem_tbl)["history_rpc_endpoint"].as_string()) {
        topo.history_rpc_endpoint = hre->get();
      }
    }

    // Populate SiteExtrinsicsConfig fallback from sibling station.extrinsics.cond.toml when present.
    {
      namespace fs = std::filesystem;
      std::error_code ec;
      const fs::path ext_path = fs::path(path).parent_path() / "station.extrinsics.cond.toml";
      if (fs::is_regular_file(ext_path, ec)) {
        const toml::table ext_root = toml::parse_file(ext_path.string());
        if (const auto* params = ext_root["params"].as_table()) {
          if (const auto* sid = (*params)["site_origin_id"].as_string()) {
            topo.site.site_origin_id = sid->get();
          }
          if (const auto* tm = (*params)["t_m"].as_array(); tm != nullptr && tm->size() >= 3) {
            auto arr_d = [&](std::size_t idx, double def_v) {
              if (const auto* fp = (*tm)[idx].as_floating_point()) return fp->get();
              if (const auto* iv = (*tm)[idx].as_integer()) return static_cast<double>(iv->get());
              return def_v;
            };
            topo.site.lever_arm_x_m = arr_d(0, 0.0);
            topo.site.lever_arm_y_m = arr_d(1, 0.0);
            topo.site.lever_arm_z_m = arr_d(2, 0.0);
          }
            if (const auto* wgs = (*params)["site_origin_wgs84"].as_table()) {
            topo.site.origin_lat_deg = ReadDoubleOr(*wgs, "lat_deg", topo.site.origin_lat_deg);
            topo.site.origin_lon_deg = ReadDoubleOr(*wgs, "lon_deg", topo.site.origin_lon_deg);
            topo.site.origin_height_m = ReadDoubleOr(*wgs, "height_m", topo.site.origin_height_m);
          }
        }
      } else {
        std::cerr << "[StationTopology] WARN: sibling station.extrinsics.cond.toml missing "
                  << "alongside '" << path << "' (OD-05); site extrinsics default to identity\n";
      }
    }

    const auto* dom_node = root.get("domains");
    if (dom_node != nullptr && !dom_node->is_table()) {
      error_out = "'domains' must be a TOML table in station_topology.toml";
      return false;
    }
    const toml::table* doms = (dom_node != nullptr) ? dom_node->as_table() : nullptr;

    if (const auto* sf = root["safety"].as_table()) {
      if (const auto* ts = (*sf)["time_source"].as_string()) {
        if (ts->get() == "live") {
          topo.safety.time_source = StationTimeSource::kLive;
        } else if (ts->get() == "replay") {
          topo.safety.time_source = StationTimeSource::kReplay;
        } else {
          error_out = "safety.time_source must be 'live' or 'replay', got: " + ts->get();
          return false;
        }
      }
      if (const auto* pi = (*sf)["poll_interval_ms"].as_integer()) {
        topo.safety.poll_interval_ms = static_cast<std::uint32_t>(std::max<std::int64_t>(50, pi->get()));
      }
      if (const auto* ct = (*sf)["domain_connect_timeout_ms"].as_integer()) {
        topo.safety.domain_connect_timeout_ms =
            static_cast<std::uint32_t>(std::max<std::int64_t>(50, ct->get()));
      }
      if (const auto* rt = (*sf)["domain_read_timeout_ms"].as_integer()) {
        topo.safety.domain_read_timeout_ms =
            static_cast<std::uint32_t>(std::max<std::int64_t>(50, rt->get()));
      }
      if (sf->contains("default_max_age_s")) {
        topo.safety.default_max_age_s = std::max(0.2, ReadDoubleOr(*sf, "default_max_age_s", 5.0));
      }
      if (sf->contains("stale_warn_s")) {
        const double sw = ReadDoubleOr(*sf, "stale_warn_s", -1.0);
        if (sw <= 0.0) {
          error_out = "safety.stale_warn_s must be > 0";
          return false;
        }
        topo.safety.stale_warn_s = sw;
        topo.safety.has_explicit_stale_warn = true;
      }
      if (sf->contains("stale_interlock_s")) {
        const double si = ReadDoubleOr(*sf, "stale_interlock_s", -1.0);
        if (si <= 0.0) {
          error_out = "safety.stale_interlock_s must be > 0";
          return false;
        }
        topo.safety.stale_interlock_s = si;
        topo.safety.has_explicit_stale_interlock = true;
      }
      if (topo.safety.has_explicit_stale_warn || topo.safety.has_explicit_stale_interlock) {
        const double eff_warn = topo.safety.effective_stale_warn_s();
        const double raw_interlock = topo.safety.has_explicit_stale_interlock
                                         ? topo.safety.stale_interlock_s
                                         : (topo.safety.default_max_age_s > 0.0
                                                ? topo.safety.default_max_age_s
                                                : topo.safety.stale_interlock_s);
        if (raw_interlock < eff_warn) {
          error_out = "safety.stale_interlock_s must be >= safety.stale_warn_s";
          return false;
        }
      }
      topo.safety.max_clock_skew_s =
          std::max(0.0, ReadDoubleOr(*sf, "max_clock_skew_s", topo.safety.max_clock_skew_s));
      topo.safety.min_gain_mesh_voltage_v =
          ReadDoubleOr(*sf, "min_gain_mesh_voltage_v", topo.safety.min_gain_mesh_voltage_v);
    }
    const toml::table& lookup = (doms != nullptr) ? *doms : root;

    auto parse_key = [&](const char* key, DomainEndpointSlot& dst) -> bool {
      return ParseSlotNode(lookup.get(key), key, dst, error_out);
    };

    if (!parse_key("daq", topo.daq)) return false;
    if (!parse_key("dqm", topo.dqm)) return false;
    if (!parse_key("regimed", topo.regimed)) return false;
    if (!parse_key("lv", topo.lv)) return false;
    if (!parse_key("hv", topo.hv)) return false;
    if (!parse_key("gas", topo.gas)) return false;
    if (!parse_key("env_internal", topo.env_internal)) return false;
    if (!parse_key("env/internal", topo.env_internal)) return false;
    if (!parse_key("env_external", topo.env_external)) return false;
    if (!parse_key("env/external", topo.env_external)) return false;
    if (!parse_key("vibration_internal", topo.vibration_internal)) return false;
    if (!parse_key("vibration/internal", topo.vibration_internal)) return false;
    if (!parse_key("vibration_external", topo.vibration_external)) return false;
    if (!parse_key("vibration/external", topo.vibration_external)) return false;
    if (!parse_key("pose", topo.pose)) return false;

    DomainEndpointSlot hist_slot{};
    if (!parse_key("telem_historian", hist_slot)) return false;
    if (!parse_key("telem", hist_slot)) return false;
    if (!parse_key("telem_tap", hist_slot)) return false;
    if (!parse_key("history", hist_slot)) return false;
    if (topo.history_rpc_endpoint.empty() && !hist_slot.effective_rpc_endpoint().empty()) {
      topo.history_rpc_endpoint = hist_slot.effective_rpc_endpoint();
    }

    // Reject non-table / non-string values inside [domains] and require table for grouped domains.
    if (doms != nullptr) {
      for (const auto& [k, v] : *doms) {
        if (!v.is_table() && !v.is_string()) {
          error_out = "domain entry 'domains." + std::string(k.str()) +
                      "' must be a table or presence string";
          return false;
        }
      }
    }

    // Support nested tables [domains.env.internal] / [domains.vibration.internal] as well.
    if (const auto* env_node = lookup.get("env")) {
      const auto* env_tbl = env_node->as_table();
      if (env_tbl == nullptr) {
        error_out = "domain entry 'env' must be a table";
        return false;
      }
      if (!ParseSlotNode(env_tbl->get("internal"), "env.internal", topo.env_internal, error_out)) {
        return false;
      }
      if (!ParseSlotNode(env_tbl->get("external"), "env.external", topo.env_external, error_out)) {
        return false;
      }
    }
    if (const auto* vib_node = lookup.get("vibration")) {
      const auto* vib_tbl = vib_node->as_table();
      if (vib_tbl == nullptr) {
        error_out = "domain entry 'vibration' must be a table";
        return false;
      }
      if (!ParseSlotNode(vib_tbl->get("internal"), "vibration.internal", topo.vibration_internal,
                         error_out)) {
        return false;
      }
      if (!ParseSlotNode(vib_tbl->get("external"), "vibration.external", topo.vibration_external,
                         error_out)) {
        return false;
      }
      for (const auto& [subk, subv] : *vib_tbl) {
        const std::string sk(subk.str());
        if (sk == "internal" || sk == "external") continue;
        DomainEndpointSlot extra_slot{};
        const std::string full_name = "vibration/" + sk;
        if (!ParseSlotNode(&subv, full_name, extra_slot, error_out)) return false;
        topo.extra_domains[full_name] = std::move(extra_slot);
      }
    }
    if (const auto* env_node2 = lookup.get("env")) {
      if (const auto* env_tbl = env_node2->as_table()) {
        for (const auto& [subk, subv] : *env_tbl) {
          const std::string sk(subk.str());
          if (sk == "internal" || sk == "external") continue;
          DomainEndpointSlot extra_slot{};
          const std::string full_name = "env/" + sk;
          if (!ParseSlotNode(&subv, full_name, extra_slot, error_out)) return false;
          topo.extra_domains[full_name] = std::move(extra_slot);
        }
      }
    }

    // Parse extra N-instance slow-control domains (e.g. [domains."hv/dut"] or [domains.hv.dut]).
    if (doms != nullptr) {
      auto is_primary_key = [](std::string_view k) noexcept {
        return k == "daq" || k == "dqm" || k == "regimed" || k == "regime" || k == "lv" ||
               k == "hv" || k == "gas" || k == "env" || k == "env_internal" ||
               k == "env/internal" || k == "env_external" || k == "env/external" ||
               k == "vibration" || k == "vibration_internal" || k == "vibration/internal" ||
               k == "vibration_external" || k == "vibration/external" || k == "pose" ||
               k == "telem_historian" || k == "telem" || k == "telem_tap" || k == "history";
      };
      auto is_slot_field = [](std::string_view k) noexcept {
        return k == "presence" || k == "enabled" || k == "url" || k == "control_endpoint" ||
               k == "rpc_endpoint" || k == "state_endpoint" || k == "max_age_s" ||
               k == "stale_warn_s" || k == "stale_interlock_s";
      };

      for (const char* base_dom : {"hv", "lv", "gas", "pose"}) {
        if (const auto* btbl = doms->get_as<toml::table>(base_dom)) {
          for (const auto& [subk, subv] : *btbl) {
            const std::string sk(subk.str());
            if (is_slot_field(sk)) continue;
            if (!subv.is_table() && !subv.is_string()) continue;
            DomainEndpointSlot extra_slot{};
            const std::string full_name = std::string(base_dom) + "/" + sk;
            if (!ParseSlotNode(&subv, full_name, extra_slot, error_out)) return false;
            topo.extra_domains[full_name] = std::move(extra_slot);
          }
        }
      }

      for (const auto& [k, v] : *doms) {
        const std::string key(k.str());
        if (is_primary_key(key)) continue;
        DomainEndpointSlot extra_slot{};
        if (!ParseSlotNode(&v, key, extra_slot, error_out)) return false;
        topo.extra_domains[key] = std::move(extra_slot);
      }
    }

    out = std::move(topo);
    return true;
  } catch (const std::exception& e) {
    error_out = std::string("failed to parse station_topology.toml: ") + e.what();
    return false;
  }
}

}  // namespace muon::instrument
