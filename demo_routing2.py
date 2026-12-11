"""Demo routing 2 (BROKER + FLOWER): Fan-Out vs Topic vs Wildcard pakai task Celery asli.

Versi ini mengirim task betulan via apply_async sehingga:
- dieksekusi worker w1/w2/w3 (pembagian: w1=transfer+validasi,
  w2=transfer+rekap, w3=transfer+notifikasi)
- tercatat di Flower (http://localhost:5555 > Tasks, cari Task-ID yang tercetak)

Jalankan:
    python demo_routing2.py
"""

import glob
import json
import os

from celery import group


def _pelaku(task_id: str) -> str:
    """Lacak worker pelaksana dari log /tmp/w*.log (best-effort)."""
    import time

    for _ in range(5):
        for path in sorted(glob.glob("/tmp/w*.log")):
            try:
                with open(path, errors="replace") as f:
                    if any(task_id in line and "succeeded" in line for line in f):
                        return os.path.basename(path).replace(".log", "")
            except OSError:
                continue
        time.sleep(1)
    return "? (lihat kolom Worker di Flower)"


def demo_fanout():
    """1. Fan-Out: 1 peristiwa notifikasi -> SEMUA kanal dapat tugas."""
    from tasks import notifikasi_transaksi

    print("=== 1. Fan-Out (broadcast notifikasi ke semua kanal) ===")
    print("Padanan broadcast di Celery: group() — 1 peristiwa, tiap kanal 1 task.")
    g = group(
        notifikasi_transaksi.s("Transfer Rp500.000 berhasil! [kanal: mobile]"),
        notifikasi_transaksi.s("Transfer Rp500.000 berhasil! [kanal: email]"),
    )
    res = g.apply_async()
    print(f"  task-id: {res.children and [r.id for r in res.children]}")
    hasil = res.get(timeout=30)
    for r, h in zip(res.children, hasil):
        print(f"  {r.id} dikerjakan { _pelaku(r.id)} -> {json.dumps(h)}")
    print("  Kesimpulan: KEDUA kanal dapat salinan tugas (broadcast). "
          "Hanya w3 yang bisa, karena hanya w3 yang listen q_notifikasi.\n")
    return hasil


def demo_topic():
    """2. Topic: routing_key EKSAK menentukan worker mana yang bisa ambil."""
    from tasks import proses_transfer, validasi_transaksi

    print("=== 2. Topic (routing eksak: transaksi.transfer vs transaksi.validasi) ===")
    t1 = proses_transfer.apply_async(
        args=["8800001234", "8863050501", 500000],
        exchange="bank", routing_key="transaksi.transfer",
    )
    print(f"  terkirim transfer {t1.id} (routing_key=transaksi.transfer)")
    v1 = validasi_transaksi.apply_async(
        args=["TRX-001", "8800001234", "8863050501", 500000, 2000000],
        exchange="bank", routing_key="transaksi.validasi",
    )
    print(f"  terkirim validasi {v1.id} (routing_key=transaksi.validasi)")
    ht, hv = t1.get(timeout=30), v1.get(timeout=30)
    print(f"  transfer {t1.id} dikerjakan {_pelaku(t1.id)} -> total_debet={ht['total_debet']}")
    print(f"  validasi {v1.id} dikerjakan {_pelaku(v1.id)} -> valid={hv['valid']}")
    print("  Kesimpulan: transfer bisa diambil w1/w2/w3 (semuanya listen q_transfer),")
    print("  sedangkan validasi HANYA w1 (satu-satunya yang listen q_validasi).\n")
    return ht, hv


def _drain_demo2(channel, queue):
    """Ambil semua pesan mentah dari queue Kombu (untuk pembuktian wildcard)."""
    out = []
    q = queue(channel)
    while True:
        msg = q.get()
        if msg is None:
            break
        out.append(msg.payload)
        msg.ack()
    return out


def demo_wildcard():
    """3. Wildcard ASLI (* dan #) + agregat rekap Celery."""
    from kombu import Connection, Exchange, Queue

    from celery_app import BROKER_URL
    from tasks import proses_transfer, rekap_keuangan

    print("=== 3. Wildcard (pola * dan # di atas topic exchange) ===")
    print("Aturan: '*' = tepat 1 kata, '#' = 0 kata atau lebih (dipisah titik).")
    print("Bagian A: pembuktian pola di broker RabbitMQ yang sama.")
    print("Bagian B: agregat Celery (3 transfer -> 1 rekap) agar tercatat di Flower.\n")

    # ---------- Bagian A: wildcard beneran via Kombu ----------
    # Pakai exchange khusus 'bank_demo2' (bukan 'bank') agar pesan mentah
    # TIDAK nyasar ke antrean Celery (q_transfer/q_validasi) dan bikin worker error.
    try:
        conn = Connection(BROKER_URL)
        conn.ensure_connection(max_retries=3)
        ch = conn.channel()
        ex = Exchange("bank_demo2", type="topic")
        q_star = Queue("demo2_wild_star", exchange=ex, routing_key="transaksi.*")
        q_hash = Queue("demo2_wild_hash", exchange=ex, routing_key="transaksi.#")
        q_star(ch).declare()
        q_hash(ch).declare()
        _drain_demo2(ch, q_star)
        _drain_demo2(ch, q_hash)

        uji = [
            "transaksi.transfer",          # 2 level -> * YA, # YA
            "transaksi.validasi",          # 2 level -> * YA, # YA
            "transaksi.transfer.berhasil", # 3 level -> * TIDAK, # YA
            "transaksi",                   # 1 level -> * TIDAK, # YA
            "kliring.masuk",               # negatif -> keduanya TIDAK
        ]
        prod = conn.Producer(ch)
        for i, rk in enumerate(uji, 1):
            prod.publish({"n": i, "routing_key": rk}, exchange=ex, routing_key=rk)
        rs = _drain_demo2(ch, q_star)
        rh = _drain_demo2(ch, q_hash)
        print("  kirim 5 pesan: transaksi.transfer, transaksi.validasi,")
        print("                 transaksi.transfer.berhasil, transaksi, kliring.masuk")
        print(f"  -> binding 'transaksi.*' terima {len(rs)} pesan: {[m['routing_key'] for m in rs]}")
        print("     ('*' hanya cocok 2-level)")
        print(f"  -> binding 'transaksi.#' terima {len(rh)} pesan: {[m['routing_key'] for m in rh]}")
        print("     ('#' cocok transaksi.* + .berhasil + transaksi saja, kliring TIDAK)")
        conn.release()
    except Exception as exc:  # noqa: BLE001
        print(f"  [Bagian A dilewati] broker tidak terjangkau: {exc}")
        print("  Pastikan RabbitMQ jalan, lalu ulangi demo ini.")

    # ---------- Bagian B: agregat Celery (tetap, untuk Flower) ----------
    print("\n  Bagian B: kirim 3 transfer (kecil/sedang/besar), lalu 1 rekap.")
    g = group(
        proses_transfer.s("8812340001", "8856780501", 75000),    # kecil
        proses_transfer.s("8811110002", "8822220502", 250000),   # sedang
        proses_transfer.s("8833330003", "8844440503", 1000000),  # besar
    )
    res = g.apply_async()
    hasil = res.get(timeout=30)
    for r in res.children:
        print(f"  transfer {r.id} dikerjakan {_pelaku(r.id)}")
    total_list = [h["total_debet"] for h in hasil]
    rk = rekap_keuangan.apply_async(
        args=[total_list], exchange="bank", routing_key="keuangan.rekap",
    )
    print(f"  terkirim rekap {rk.id} (routing_key=keuangan.rekap)")
    hr = rk.get(timeout=30)
    print(f"  rekap {rk.id} dikerjakan {_pelaku(rk.id)} -> {json.dumps(hr)}")
    print("  Kesimpulan: (A) '*' = 1 kata, '#' = 0..N kata — terbukti di broker;")
    print("  (B) 1 layanan rekap bisa agregat semua varian tanpa binding satu per satu.\n")
    return hasil, hr


def main():
    print("[demo_routing2] task Celery asli -> tercatat di Flower > Tasks\n")
    demo_fanout()
    demo_topic()
    demo_wildcard()
    print("--- Selesai. Buka Flower > Tasks dan cari Task-ID di atas; ---")
    print("--- kolom Worker menunjukkan w1 / w2 / w3 pelaksananya.  ---")


if __name__ == "__main__":
    main()
