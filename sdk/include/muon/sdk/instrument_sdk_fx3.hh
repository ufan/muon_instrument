#pragma once

#include <string>

namespace muon::sdk::fx3 {

/// Ensures the physical Cypress FX3 USB 3.0 board adapter (`Muon::DaqFx3` / `fx3_adas1128`,
/// carrying `libusb-1.0` behind PIMPL) is linked and registered in `Muon::DaqCore`'s
/// `BoardVariantRegistry` (`ADR-019` §3 amendment, `ADR-023` §3).
///
/// Base `Muon::InstrumentSdk` (`libmuon_instrument_sdk.so.1`) remains 100% `libusb`-free;
/// applications requiring direct-host physical FX3 USB readout link `Muon::InstrumentSdk::Fx3`
/// (`libmuon_instrument_sdk_fx3.so.1`) and call `EnsureFx3UsbRegistered()` before starting
/// `InstrumentRuntime` with `frame_source_mode = "fx3_usb"`.
bool EnsureFx3UsbRegistered(std::string* error_out = nullptr);

/// Returns `true` when the `fx3_adas1128` USB board variant is available in the current process.
[[nodiscard]] bool IsFx3UsbAvailable() noexcept;

}  // namespace muon::sdk::fx3
