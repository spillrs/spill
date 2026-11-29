use crate::encoding::hex_key;
use serde_json::{Value, json};
use spill::engine::torrent::{TorrentPhase, TorrentStatus, telemetry};

pub fn phase(status: &TorrentStatus, recheck: bool) -> &'static str {
    match status.progress.phase {
        TorrentPhase::Starting => "starting",
        TorrentPhase::ResolvingMetadata => "metadata",
        TorrentPhase::PreparingDestination => "recovering",
        TorrentPhase::Checking => "checking",
        _ if recheck => "checking",
        TorrentPhase::Recovering => "recovering",
        TorrentPhase::Stopping | TorrentPhase::Stopped => "stopping",
        TorrentPhase::Seeding => "seeding",
        TorrentPhase::Downloading if status.progress.completed => "seeding",
        TorrentPhase::Downloading => "downloading",
    }
}

pub fn transfer_summary(s: &TorrentStatus) -> Value {
    json!({"ready":s.progress.ready,"completed":s.progress.completed,
        "metadata_error":s.diagnostics.as_ref().and_then(|d|d.metadata_error.as_ref()),
        "active_peers":s.progress.active_peers,"downloaded_bytes":s.progress.downloaded_bytes,
        "uploaded_bytes":s.progress.uploaded_bytes,
        "hash_failed_bytes":s.progress.hash_failed_bytes,"hash_failed_pieces":s.progress.hash_failed_pieces,
        "download_bytes_per_second":s.progress.download_bytes_per_second,"upload_bytes_per_second":s.progress.upload_bytes_per_second})
}

pub fn transfer(s: &TorrentStatus) -> Value {
    let peers: Vec<_> = s
        .diagnostics
        .iter()
        .flat_map(|d| &d.peers)
        .map(peer)
        .collect();
    let trackers: Vec<_> = s.diagnostics.iter().flat_map(|d| &d.trackers).map(|t| json!({
        "swarm":hex_key(t.swarm),"url":t.url,"tier":t.tier,"slot":t.slot,"state":t.state,"active":t.active,"exchanges":t.exchanges,
        "failures":t.failures,"last_reply_ago_ms":t.last_reply_ago_ms,"next_announce_ms":t.next_announce_ms,
        "seeders":t.seeders,"leechers":t.leechers,"peers_returned":t.peers_returned,"error":t.error,"warning":t.warning,
    })).collect();
    let web_seeds: Vec<_> = s
        .diagnostics
        .iter()
        .flat_map(|d| &d.web_seeds)
        .map(|w| {
            json!({
                "url":w.url,"state":w.state,"last_event_ago_ms":w.last_event_ago_ms,"error":w.error,
            })
        })
        .collect();
    let dht: Vec<_> = s.diagnostics.iter().flat_map(|d| &d.dht).map(|d| json!({
        "swarm":hex_key(d.swarm),"node_ids":d.node_ids.map(|id| id.map(|id| hex_key(id.0))),
        "external_addresses":d.external_addresses,"lookup_pending":d.lookup_pending,"next_lookup_ms":d.next_lookup_ms,"last_lookup_ago_ms":d.last_lookup_ago_ms,
        "queried":d.queried,"announced":d.announced,"peers_returned":d.peers_returned,"error":d.error,
    })).collect();
    let storage = s.diagnostics.as_ref().and_then(|d| d.storage).map(|storage| json!({
        "operation":storage.operation,"operation_age_ms":storage.since.elapsed().as_millis(),
        "hashes_in_flight":storage.hashes_in_flight,"reads_in_flight":storage.reads_in_flight,"s3":storage.s3,
    }));
    let holepunch = s.diagnostics.as_ref().map(|d| {
        let h = d.holepunch;
        json!({"rendezvous_started":h.rendezvous_started,"remote_errors":h.remote_errors,
            "rendezvous_expired":h.rendezvous_expired,"punches_queued":h.punches_queued,"punches_expired":h.punches_expired})
    });
    json!({"ready":s.progress.ready,"completed":s.progress.completed,
        "diagnostics_age_ms":s.diagnostics.as_ref().and_then(|d|d.sampled_at).map(|at|at.elapsed().as_millis()),
        "storage":storage,"holepunch":holepunch,
        "metadata_error":s.diagnostics.as_ref().and_then(|d|d.metadata_error.as_ref()),
        "active_peers":s.progress.active_peers,"downloaded_bytes":s.progress.downloaded_bytes,
        "uploaded_bytes":s.progress.uploaded_bytes,
        "hash_failed_bytes":s.progress.hash_failed_bytes,"hash_failed_pieces":s.progress.hash_failed_pieces,
        "download_bytes_per_second":s.progress.download_bytes_per_second,"upload_bytes_per_second":s.progress.upload_bytes_per_second,
        "utp_retransmits":s.diagnostics.as_ref().map(|d|d.utp_retransmits),
        "pending_contacts":s.diagnostics.as_ref().map(|d|d.pending_contacts),
        "writer_free_slots":s.diagnostics.as_ref().map(|d|d.writer_free_slots),
        "upload_reads_in_flight":s.diagnostics.as_ref().map(|d|d.upload_reads_in_flight),
        "upload_reads_finished":s.diagnostics.as_ref().map(|d|d.upload_reads_finished),
        "peers":peers,"trackers":trackers,"web_seeds":web_seeds,"dht":dht})
}

fn peer(p: &telemetry::PeerStatus) -> Value {
    let d = &p.detail;
    json!({"connection":p.connection,"endpoint":p.endpoint,"client":p.client,"direction":p.direction,
        "transport":p.transport,"encryption":p.encryption,"utp_retransmits":p.utp_retransmits,"source":p.source,"web_seed_url":p.web_seed_url,
        "download_bytes_per_second":p.download_bytes_per_second,"upload_bytes_per_second":p.upload_bytes_per_second,
        "detail":{"downloaded_bytes":d.downloaded_bytes,"uploaded_bytes":d.uploaded_bytes,
            "established":d.established,"fast_extension":d.fast_extension,"remote_choking":d.remote_choking,
            "local_interested":d.local_interested,"remote_interested":d.remote_interested,"remote_upload_only":d.remote_upload_only,"local_choking":d.local_choking,
            "upload_slot":d.upload_slot,"pending_upload_requests":d.pending_upload_requests,"has_needed_pieces":d.has_needed_pieces,
            "retiring":d.retiring,"output_blocked":d.output_blocked,"assigned_requests":d.assigned_requests,
            "authorized_requests":d.authorized_requests,"request_queue":d.request_queue,
            "ignored_frames_remaining":d.ignored_frames_remaining,"ignored_bytes_remaining":d.ignored_bytes_remaining}})
}
