import socket
import threading
import time
from datetime import datetime

# ===== 強化テスト設定 =====
# あえて「単一IP・単一ポート」に固定することで、NAPTのポート再利用を防ぎ240上限を直撃させる
TARGET_IP = "192.0.2.1"
TARGET_PORT = 443

# UDPとTCPの同時負荷（240ポート上限を大きく超える設定）
MAX_UDP_SOCKETS = 350     # 同じ宛先宛に350ポートを消費させる
STEP_UDP = 50
STEP_INTERVAL = 1.0

# 死活監視先（IPv4 / IPv6）
V4_CHECK = ("1.1.1.1", 443)
V6_CHECK = ("2606:4700:4700::1111", 443)
CHECK_TIMEOUT = 1.5

stop_event = threading.Event()
state = {"phase": "INIT", "udp": 0, "tcp_tries": 0, "v4_ng": 0}


def check_tcp(family, target):
    try:
        with socket.socket(family, socket.SOCK_STREAM) as s:
            s.settimeout(CHECK_TIMEOUT)
            s.connect(target)
        return True
    except OSError:
        return False


def monitor():
    while not stop_event.is_set():
        now = datetime.now().strftime("%H:%M:%S")
        v4_ok = check_tcp(socket.AF_INET, V4_CHECK)
        v6_ok = check_tcp(socket.AF_INET6, V6_CHECK)
        if not v4_ok:
            state["v4_ng"] += 1

        print(
            f"[{now}] {state['phase']:10s} | UDP: {state['udp']:3d} | TCP試行: {state['tcp_tries']:4d} "
            f"| IPv4: {'OK' if v4_ok else 'NG!!'} | IPv6: {'OK' if v6_ok else 'NG!!'}",
            flush=True,
        )
        if not v4_ok and v6_ok:
            print("  >>> 再現！ IPv6生存・IPv4のみ切断中", flush=True)
        time.sleep(1.5)


def tcp_syn_burst(stop_burst):
    """同じ宛先へ非同期にTCP SYNを連打し、ハーフオープン状態のエントリを積み上げる"""
    pending = []
    while not stop_burst.is_set() and not stop_event.is_set():
        for _ in range(30):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.setblocking(False)
            try:
                s.connect((TARGET_IP, TARGET_PORT))
            except BlockingIOError:
                pass
            except OSError:
                s.close()
                continue
            pending.append(s)
            state["tcp_tries"] += 1

        # 古いソケットを整理してPC側の上限パンクを防ぐ
        if len(pending) > 300:
            for s in pending[:100]:
                s.close()
            del pending[:100]

        time.sleep(0.5)

    for s in pending:
        s.close()


def main():
    udp_sockets = []
    stop_burst = threading.Event()

    mon_t = threading.Thread(target=monitor, daemon=True)
    mon_t.start()

    try:
        # Phase 1: 同一宛先(192.0.2.1:443)へUDP 350ポートを一気に確保
        state["phase"] = "UDP_FLOOD"
        print("Phase 1: 単一宛先へのUDPポート枯渇テスト開始...")
        while len(udp_sockets) < MAX_UDP_SOCKETS:
            for _ in range(STEP_UDP):
                if len(udp_sockets) >= MAX_UDP_SOCKETS:
                    break
                s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                s.sendto(b"x", (TARGET_IP, TARGET_PORT))
                udp_sockets.append(s)
                state["udp"] = len(udp_sockets)
            time.sleep(STEP_INTERVAL)

        # Phase 2: UDPを維持したまま、さらにTCP SYNバーストを30秒間重ねる
        state["phase"] = "UDP+TCP"
        print("\nPhase 2: UDP維持 + TCP接続バーストを30秒間重ねます...")
        burst_t = threading.Thread(target=tcp_syn_burst, args=(stop_burst,), daemon=True)
        burst_t.start()

        end_time = time.time() + 30
        while time.time() < end_time:
            for s in udp_sockets:
                try:
                    s.sendto(b"k", (TARGET_IP, TARGET_PORT))
                except OSError:
                    pass
            time.sleep(2.0)

        stop_burst.set()
        burst_t.join(timeout=2.0)

        # Phase 3: 全解放して復帰を見る
        state["phase"] = "RECOVER"
        print("\nPhase 3: 全ソケット解放。30秒間、自動復帰するか監視します...")
        for s in udp_sockets:
            s.close()
        udp_sockets.clear()
        state["udp"] = 0
        time.sleep(30)

    except KeyboardInterrupt:
        print("\n中断しました。")
    finally:
        stop_burst.set()
        for s in udp_sockets:
            s.close()
        stop_event.set()
        mon_t.join(timeout=2.0)
        print(f"\nテスト終了 (IPv4失敗検知回数: {state['v4_ng']})")


if __name__ == "__main__":
    main()