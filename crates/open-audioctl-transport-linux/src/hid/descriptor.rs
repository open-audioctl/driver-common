//! USB HID report descriptor parsing and Linux `sysfs` inspection helpers.

use std::fs;
use std::path::{Path, PathBuf};

use open_audioctl_transport::TransportError;
pub use open_audioctl_transport::hid::{
    HidReport, HidReportKind, HidReportSummary, parse_hid_reports,
};

use crate::map_io_error;

fn hidraw_sysfs_dir(hidraw_path: &Path) -> Result<PathBuf, TransportError> {
    let name = hidraw_path
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|n| !n.is_empty() && !n.contains(".."))
        .ok_or_else(|| TransportError::NotFound("invalid hidraw device path".to_owned()))?;
    Ok(Path::new("/sys/class/hidraw").join(name))
}

/// Read and parse the Linux sysfs HID report descriptor for `hidraw_path` (e.g. `/dev/hidraw3`).
///
/// # Errors
///
/// Returns [`TransportError::NotFound`], [`TransportError::PermissionDenied`], or
/// [`TransportError::Io`] if the sysfs descriptor cannot be read.
pub fn read_sysfs_hid_reports(hidraw_path: &Path) -> Result<HidReportSummary, TransportError> {
    let descriptor_path = hidraw_sysfs_dir(hidraw_path)?
        .join("device")
        .join("report_descriptor");
    let raw = fs::read(&descriptor_path)
        .map_err(|err| map_io_error("read sysfs hid report descriptor", &err))?;
    Ok(HidReportSummary::from_descriptor(&raw))
}

pub(super) fn read_sysfs_usb_interface_number(hidraw_path: &Path) -> Option<u8> {
    let sysfs = hidraw_sysfs_dir(hidraw_path).ok()?;
    let iface_path = sysfs.join("device").join("..").join("bInterfaceNumber");
    let raw = fs::read_to_string(iface_path).ok()?;
    u8::from_str_radix(raw.trim(), 16).ok()
}

pub(super) fn parse_hid_id_vid_pid(uevent: &str) -> Option<(u16, u16)> {
    let hid_id = uevent
        .lines()
        .find_map(|line| line.strip_prefix("HID_ID="))?;
    let mut parts = hid_id.split(':');
    let _bus = parts.next()?;
    let vid = u16::from_str_radix(parts.next()?.trim(), 16).ok()?;
    let pid = u16::from_str_radix(parts.next()?.trim(), 16).ok()?;
    Some((vid, pid))
}

pub(super) fn scan_sysfs_hidraw_for_vid_pid(
    vendor_id: u16,
    product_id: u16,
    required_interface: Option<u8>,
) -> Vec<PathBuf> {
    let root = Path::new("/sys/class/hidraw");
    let Ok(entries) = fs::read_dir(root) else {
        return Vec::new();
    };
    let mut matches = Vec::new();
    for entry in entries.flatten() {
        let sys_entry = entry.path();
        let Ok(uevent) = fs::read_to_string(sys_entry.join("device").join("uevent")) else {
            continue;
        };
        let Some((vid, pid)) = parse_hid_id_vid_pid(&uevent) else {
            continue;
        };
        if vid != vendor_id || pid != product_id {
            continue;
        }
        let dev_path = Path::new("/dev").join(entry.file_name());
        if let Some(req_if) = required_interface
            && read_sysfs_usb_interface_number(&dev_path) != Some(req_if)
        {
            continue;
        }
        matches.push(dev_path);
    }
    matches.sort();
    matches
}

#[cfg(test)]
mod tests {
    use super::{HidReportKind, HidReportSummary, parse_hid_id_vid_pid, parse_hid_reports};

    #[test]
    fn parses_vendor_hid_reports() {
        let descriptor = [
            0x06, 0x13, 0xff, 0x09, 0x01, 0xa1, 0x01, 0x15, 0x00, 0x26, 0xff, 0x00, 0x85, 0x06,
            0x09, 0x00, 0x75, 0x08, 0x95, 0x3d, 0x91, 0x02, 0x85, 0x07, 0x09, 0x00, 0x75, 0x08,
            0x95, 0x3d, 0x81, 0x02, 0xc0,
        ];

        let reports = parse_hid_reports(&descriptor);

        assert!(reports.iter().any(|report| {
            report.usage_page == 0xff13
                && report.report_id == Some(0x06)
                && report.kind == HidReportKind::Output
                && report.byte_len == 61
        }));
        assert!(reports.iter().any(|report| {
            report.usage_page == 0xff13
                && report.report_id == Some(0x07)
                && report.kind == HidReportKind::Input
                && report.byte_len == 61
        }));

        let summary = HidReportSummary::from_descriptor(&descriptor);
        assert_eq!(summary.usage_pages, vec![0xff13]);
        assert!(summary.has_report(HidReportKind::Output, 0x06));
        assert!(summary.has_report(HidReportKind::Input, 0x07));
        assert!(!summary.has_report(HidReportKind::Feature, 0x02));
        assert!(
            summary
                .has_all_reports(&[(HidReportKind::Output, 0x06), (HidReportKind::Input, 0x07),])
        );
        assert!(!summary.has_all_reports(&[
            (HidReportKind::Output, 0x06),
            (HidReportKind::Feature, 0x02),
        ]));
    }

    #[test]
    fn parses_hid_id_from_uevent() {
        let uevent = "DRIVER=hid-generic\nHID_ID=0003:00001532:00000A61\nHID_NAME=Razer\n";
        assert_eq!(parse_hid_id_vid_pid(uevent), Some((0x1532, 0x0a61)));
    }
}
