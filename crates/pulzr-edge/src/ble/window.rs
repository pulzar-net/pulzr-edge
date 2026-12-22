//! One interval's advertisements, folded to one entry per device: the
//! latest data and the best signal heard, as `pulzr-ble` has always sent.
//!
//! A device admitted by its whole address (one registered by MAC, such as an
//! S7 counter) does not wait for the interval: new data is sent [`SETTLE`]
//! after it changed (time for the scan response to follow the advert), at
//! most once per [`MIN_GAP`]. A count that rose is in Pulzr within a second,
//! not ten. Devices admitted by a prefix (a beacon maker's OUI) keep the
//! interval: a beacon that rotates its frames would change on every advert.
//!
//! Once Pulzr has sent a [`Filter`] (`ble.filter`), it replaces the configured
//! prefixes: the registered devices always, and everything else only while
//! the filter sniffs, past its rules. Every advert stored is storage the
//! gateway's organization pays for, so a gateway Pulzr manages sends only
//! what is registered unless someone asked for more.

use std::collections::HashMap;

use bluetooth_host::{Address, Report};

/// Devices remembered per interval; past this, new devices wait for the next.
const MAX_DEVICES: usize = 4096;
/// How long a changed device waits for the rest of its advertising event.
pub const SETTLE: f64 = 0.3;
/// The least time between two changes sent for one device, seconds.
pub const MIN_GAP: f64 = 1.0;

/// What one device sent during an interval.
#[derive(Debug, Clone, PartialEq)]
pub struct Heard {
    /// The address it advertised from.
    pub address: Address,
    /// The identity a private address resolved to.
    pub identity: Option<Address>,
    /// The latest advertising data.
    pub data: Vec<u8>,
    /// The latest scan response, when scanning actively.
    pub scan_response: Option<Vec<u8>>,
    /// The best RSSI of the interval, dBm.
    pub rssi: i8,
    /// TX power from the extended header, dBm.
    pub tx_power: Option<i8>,
    /// What kind of advertisement: `adv_ind`, `adv_scan_ind`, `adv_nonconn_ind`,
    /// `adv_direct_ind`, or `ext_*` for extended advertising.
    pub kind: &'static str,
    /// The latest advertisement came on the LE Coded PHY (long range).
    pub coded: bool,
    /// When it was last heard, seconds since the epoch.
    pub ts: f64,
}

impl Heard {
    /// The identity if resolved, else the address.
    pub fn device(&self) -> Address {
        self.identity.unwrap_or(self.address)
    }

    /// The advertising data and scan response, as sent.
    pub fn bytes(&self) -> Vec<u8> {
        let mut b = self.data.clone();
        if let Some(r) = &self.scan_response {
            b.extend_from_slice(r);
        }
        b
    }
}

fn kind(r: &Report) -> &'static str {
    match (r.legacy, r.connectable, r.scannable, r.directed) {
        (true, true, _, true) => "adv_direct_ind",
        (true, true, _, false) => "adv_ind",
        (true, false, true, _) => "adv_scan_ind",
        (true, false, false, _) => "adv_nonconn_ind",
        (false, true, _, _) => "ext_connectable",
        (false, false, true, _) => "ext_scannable",
        (false, false, false, _) => "ext_nonconn",
    }
}

/// Pulzr's `ble.filter`: whether devices nobody registered are sent, and
/// which. Each rule that is set must pass; within a rule, any entry does.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Filter {
    /// Send devices nobody registered at all.
    pub sniff: bool,
    /// None weaker than this, dBm (on top of the configured `min_rssi`).
    pub min_rssi: Option<i8>,
    /// Only those with Manufacturer Specific Data from one of these companies.
    pub companies: Vec<u16>,
    /// Only those whose local name starts with one of these.
    pub names: Vec<String>,
    /// Only those whose address (or identity) starts with one of these
    /// prefixes, most significant byte first.
    pub macs: Vec<Vec<u8>>,
}

impl Filter {
    /// Whether a device nobody registered is sent.
    pub fn passes(&self, r: &Report) -> bool {
        if !self.sniff || self.min_rssi.is_some_and(|m| r.rssi < m) {
            return false;
        }
        let starts = |a: &Address| {
            let msb: Vec<u8> = a.bytes.iter().rev().copied().collect();
            self.macs.iter().any(|p| msb.starts_with(p))
        };
        if !self.macs.is_empty() && !(starts(&r.address) || r.identity.as_ref().is_some_and(starts))
        {
            return false;
        }
        if self.companies.is_empty() && self.names.is_empty() {
            return true;
        }
        let mut adv = bluetooth_adv::Advertisement::parse(&r.data);
        if let Some(s) = &r.scan_response {
            adv.extend(s);
        }
        (self.companies.is_empty()
            || adv
                .manufacturer_data
                .iter()
                .any(|m| self.companies.contains(&m.company_id)))
            && (self.names.is_empty()
                || adv
                    .local_name
                    .as_ref()
                    .is_some_and(|n| self.names.iter().any(|p| n.name.starts_with(p.as_str()))))
    }
}

/// The current interval.
pub struct Window {
    prefixes: Vec<Vec<u8>>,
    /// Whole addresses (MSB first): admitted even past `prefixes`, and sent
    /// as soon as they change.
    registered: std::collections::HashSet<[u8; 6]>,
    min_rssi: i8,
    /// Pulzr's filter, once it has sent one: in place of `prefixes`.
    filter: Option<Filter>,
    heard: HashMap<Address, Heard>,
    dropped: u64,
    /// What was last sent for each device admitted by its whole address,
    /// and when.
    sent: HashMap<Address, (Vec<u8>, f64)>,
    /// Those whose new data goes out at the time given.
    due: HashMap<Address, f64>,
}

impl Window {
    /// Admits devices whose address or identity starts with one of
    /// `prefixes` (most significant byte first); none admits all.
    pub fn new(prefixes: Vec<Vec<u8>>, min_rssi: i8) -> Self {
        Window {
            registered: prefixes
                .iter()
                .filter_map(|p| <[u8; 6]>::try_from(p.as_slice()).ok())
                .collect(),
            prefixes,
            min_rssi,
            filter: None,
            heard: HashMap::new(),
            dropped: 0,
            sent: HashMap::new(),
            due: HashMap::new(),
        }
    }

    /// Registered by its whole address, not admitted by a prefix.
    fn registered(&self, a: &Address) -> bool {
        let mut msb = a.bytes;
        msb.reverse();
        self.registered.contains(&msb)
    }

    /// The devices Pulzr says are registered (`ble.admit`), on top of the
    /// configured prefixes.
    pub fn register(&mut self, macs: &[[u8; 6]], prefixes: &[Vec<u8>]) {
        self.registered = prefixes
            .iter()
            .filter_map(|p| <[u8; 6]>::try_from(p.as_slice()).ok())
            .chain(macs.iter().copied())
            .collect();
        self.sent.retain(|a, _| {
            let mut msb = a.bytes;
            msb.reverse();
            macs.contains(&msb) || prefixes.iter().any(|p| p.as_slice() == msb)
        });
    }

    /// Pulzr's filter (`ble.filter`), in place of the configured prefixes.
    pub fn filter(&mut self, f: Option<Filter>) {
        self.filter = f;
    }

    fn admitted(&self, a: &Address) -> bool {
        if self.prefixes.is_empty() || self.registered(a) {
            return true;
        }
        let msb: Vec<u8> = a.bytes.iter().rev().copied().collect();
        self.prefixes.iter().any(|p| msb.starts_with(p))
    }

    /// Folds one report in.
    pub fn add(&mut self, r: &Report, ts: f64) {
        if r.rssi < self.min_rssi {
            return;
        }
        let reg = self.registered(&r.address) || r.identity.is_some_and(|i| self.registered(&i));
        let admitted = match &self.filter {
            Some(f) => reg || f.passes(r),
            None => self.admitted(&r.address) || r.identity.is_some_and(|i| self.admitted(&i)),
        };
        if !admitted {
            return;
        }
        let device = r.device();
        if !self.heard.contains_key(&device) && self.heard.len() >= MAX_DEVICES {
            self.dropped += 1;
            return;
        }
        let kind = kind(r);
        let h = self.heard.entry(device).or_insert_with(|| Heard {
            address: r.address,
            identity: r.identity,
            data: Vec::new(),
            scan_response: None,
            rssi: r.rssi,
            tx_power: None,
            kind,
            coded: false,
            ts,
        });
        h.address = r.address;
        h.identity = r.identity;
        h.data = r.data.clone();
        if r.scan_response.is_some() {
            h.scan_response = r.scan_response.clone();
        }
        h.rssi = h.rssi.max(r.rssi);
        h.tx_power = r.tx_power.or(h.tx_power);
        h.kind = kind;
        h.coded = r.primary_phy == bluetooth_host::Phy::LeCoded;
        h.ts = ts;
        if reg && !self.due.contains_key(&device) {
            let bytes = h.bytes();
            match self.sent.get(&device) {
                Some((b, _)) if *b == bytes => {}
                Some((_, at)) => {
                    self.due.insert(device, (ts + SETTLE).max(at + MIN_GAP));
                }
                None => {
                    self.due.insert(device, ts + SETTLE);
                }
            }
        }
    }

    /// Changed devices whose time has come.
    pub fn drain_due(&mut self, now: f64) -> Vec<Heard> {
        let ready: Vec<Address> = self
            .due
            .iter()
            .filter(|(_, t)| **t <= now)
            .map(|(a, _)| *a)
            .collect();
        let v: Vec<Heard> = ready
            .iter()
            .filter_map(|a| {
                self.due.remove(a);
                self.heard.remove(a)
            })
            .collect();
        self.mark_sent(&v, now);
        v
    }

    fn mark_sent(&mut self, v: &[Heard], now: f64) {
        for h in v {
            if self.sent.len() >= MAX_DEVICES && !self.sent.contains_key(&h.device()) {
                self.sent.clear(); // ponytail: forgets all at the cap; worst case one early send each
            }
            if self.registered(&h.device()) || self.registered(&h.address) {
                self.sent.insert(h.device(), (h.bytes(), now));
            }
        }
    }

    /// The interval's devices; starts the next interval.
    pub fn drain(&mut self) -> Vec<Heard> {
        if self.dropped > 0 {
            tracing::warn!(
                dropped = self.dropped,
                "more devices than one interval holds"
            );
            self.dropped = 0;
        }
        let mut v: Vec<Heard> = self.heard.drain().map(|(_, h)| h).collect();
        v.sort_by_key(Heard::device);
        self.due.clear();
        let now = v.iter().map(|h| h.ts).fold(0.0, f64::max);
        self.mark_sent(&v, now);
        v
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::SystemTime;

    fn report(addr: &str, rssi: i8, data: &[u8]) -> Report {
        Report {
            address: addr.parse().unwrap(),
            identity: None,
            rssi,
            tx_power: None,
            primary_phy: bluetooth_host::Phy::Le1m,
            secondary_phy: None,
            sid: None,
            periodic_interval: None,
            connectable: false,
            scannable: false,
            directed: false,
            legacy: true,
            direct_address: None,
            data: data.to_vec(),
            scan_response: None,
            truncated: false,
            time: SystemTime::now(),
        }
    }

    #[test]
    fn latest_data_best_signal_admitted_only() {
        let mut w = Window::new(vec![vec![0xbc, 0x57, 0x29]], -100);
        w.add(&report("BC:57:29:00:00:01", -80, &[1]), 1.0);
        w.add(&report("BC:57:29:00:00:01", -60, &[2]), 2.0);
        w.add(&report("BC:57:29:00:00:01", -90, &[3]), 3.0);
        w.add(&report("11:22:33:44:55:66", -40, &[9]), 3.0);
        w.add(&report("BC:57:29:00:00:02", -101, &[9]), 3.0);
        let v = w.drain();
        assert_eq!(v.len(), 1);
        assert_eq!((v[0].data.clone(), v[0].rssi, v[0].ts), (vec![3], -60, 3.0));
        assert_eq!(v[0].kind, "adv_nonconn_ind");
        assert!(w.drain().is_empty(), "a new interval starts empty");
    }

    #[test]
    fn a_registered_device_is_sent_when_it_changes() {
        let mut w = Window::new(
            vec![vec![0xbc, 0x57, 0x29], hex::decode("E1D57DEB7A76").unwrap()],
            -100,
        );
        w.add(&report("E1:D5:7D:EB:7A:76", -70, &[1]), 10.0);
        w.add(&report("BC:57:29:00:00:01", -70, &[1]), 10.0);
        assert!(w.drain_due(10.2).is_empty(), "waits for the scan response");
        let v = w.drain_due(10.3);
        assert_eq!(
            v.len(),
            1,
            "a first sighting goes at once; the beacon waits"
        );
        w.add(&report("E1:D5:7D:EB:7A:76", -70, &[1]), 10.5);
        assert!(
            w.drain_due(20.0).is_empty(),
            "the same bytes are not a change"
        );
        w.add(&report("E1:D5:7D:EB:7A:76", -70, &[2]), 10.6);
        assert!(w.drain_due(11.0).is_empty(), "at most one change a second");
        assert_eq!(w.drain_due(11.3)[0].data, vec![2]);
        let rest = w.drain();
        assert_eq!(rest.len(), 1, "the beacon keeps the interval");
        w.add(&report("E1:D5:7D:EB:7A:76", -70, &[2]), 21.0);
        assert!(w.drain_due(30.0).is_empty());
    }

    #[test]
    fn pulzr_registers_devices_past_the_prefixes() {
        let oui = vec![vec![0xbc, 0x57, 0x29]];
        let mut w = Window::new(oui.clone(), -100);
        w.add(&report("E1:D5:7D:EB:7A:76", -70, &[1]), 1.0);
        assert!(w.drain().is_empty(), "not admitted yet");
        w.register(&[[0xe1, 0xd5, 0x7d, 0xeb, 0x7a, 0x76]], &oui);
        w.add(&report("E1:D5:7D:EB:7A:76", -70, &[1]), 2.0);
        assert_eq!(w.drain_due(2.3).len(), 1, "admitted, and sent at once");
        w.register(&[], &oui);
        w.add(&report("E1:D5:7D:EB:7A:76", -70, &[1]), 3.0);
        assert!(w.drain().is_empty(), "removed");
    }

    #[test]
    fn pulzrs_filter_replaces_the_prefixes() {
        let oui = vec![vec![0xbc, 0x57, 0x29]];
        let s7 = [0xe1, 0xd5, 0x7d, 0xeb, 0x7a, 0x76];
        let mut w = Window::new(oui.clone(), -100);
        w.register(&[s7], &oui);
        w.filter(Some(Filter::default()));
        // Apple manufacturer data (0x004C), then a complete local name "Pixel".
        let phone = [
            4, 0xff, 0x4c, 0x00, 1, 6, 0x09, b'P', b'i', b'x', b'e', b'l',
        ];
        w.add(&report("BC:57:29:00:00:01", -60, &[1]), 1.0);
        w.add(&report("11:22:33:44:55:66", -60, &phone), 1.0);
        w.add(&report("E1:D5:7D:EB:7A:76", -60, &[1]), 1.0);
        let v = w.drain();
        assert_eq!(v.len(), 1, "registered only: the prefix no longer admits");
        assert_eq!(v[0].device().bytes[0], 0x76);

        let sniff = Filter {
            sniff: true,
            ..Filter::default()
        };
        w.filter(Some(sniff.clone()));
        w.add(&report("BC:57:29:00:00:01", -60, &[1]), 2.0);
        w.add(&report("11:22:33:44:55:66", -60, &phone), 2.0);
        assert_eq!(w.drain().len(), 2, "sniffing sends everything");

        let rules = [
            (
                Filter {
                    min_rssi: Some(-50),
                    ..sniff.clone()
                },
                0,
            ),
            (
                Filter {
                    companies: vec![0x004c],
                    ..sniff.clone()
                },
                1,
            ),
            (
                Filter {
                    companies: vec![0x0059],
                    ..sniff.clone()
                },
                0,
            ),
            (
                Filter {
                    names: vec!["Pix".into()],
                    ..sniff.clone()
                },
                1,
            ),
            (
                Filter {
                    macs: vec![vec![0x11, 0x22]],
                    ..sniff.clone()
                },
                1,
            ),
            (
                Filter {
                    macs: vec![vec![0x11, 0x22]],
                    names: vec!["S7".into()],
                    ..sniff.clone()
                },
                0,
            ),
        ];
        for (f, want) in rules {
            w.filter(Some(f.clone()));
            w.add(&report("11:22:33:44:55:66", -60, &phone), 3.0);
            w.add(&report("E1:D5:7D:EB:7A:76", -90, &[2]), 3.0);
            let v = w.drain();
            assert_eq!(
                v.len(),
                want + 1,
                "{f:?}: the registered device always, the phone {want}"
            );
        }
        w.filter(None);
        w.add(&report("BC:57:29:00:00:01", -60, &[1]), 4.0);
        assert_eq!(w.drain().len(), 1, "no filter: the prefixes again");
    }
}
