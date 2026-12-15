{ config, lib, pkgs, ... }:

let
  cfg = config.interlock.waveflow-acquisition;
  userName = "waveflow-acquisition";
  groupName = "waveflow-acquisition";
  dataDir = cfg.dataDir or "/data/waveflow-acquisition";
  stateDir = cfg.stateDir or "/run/waveflow-acquisition";
  wgInterface = "wg-acq";
  listenPort = cfg.listenPort or 57391;
  tunnelListenPort = cfg.tunnelListenPort or 51821;
  wireguardAddress = cfg.wireguardAddress or "100.64.0.2/32";
  wireguardPrivateKeyFile = cfg.wireguardPrivateKeyFile or "";
  wireguardPublicKey = cfg.wireguardPublicKey or "";
  wireguardEndpoint = cfg.wireguardEndpoint or "";
  wireguardAllowedIPs = cfg.wireguardAllowedIPs or [ "0.0.0.0/0" "::/0" ];
  wireguardDNS = cfg.wireguardDNS or [ ];

  # The Rust sidecar source lives next to this module (sidecar/ at the flake
  # root). Build it with rustPlatform so the NixOS module is self-contained.
  sidecarSrc = ./../../sidecar;

  sidecar = pkgs.rustPlatform.buildRustPackage rec {
    pname = "waveflow-acquisition-sidecar";
    version = "0.1.0";
    src = sidecarSrc;
    cargoHash = lib.placeholderHash;
    nativeBuildInputs = [ pkgs.pkg-config ];
    doCheck = false;
  };

  rqbitUrl = "http://127.0.0.1:7778";
in
{
  options.interlock.waveflow-acquisition = {
    enable = lib.mkOption {
      type = lib.types.bool;
      default = false;
      description = "WaveFlow acquisition worker: an RFC-033 client that fetches approved releases over a VPN kill switch.";
    };

    dataDir = lib.mkOption {
      type = lib.types.path;
      default = "/data/waveflow-acquisition";
      description = "Where downloads, session state, and the rqbit work dir live.";
    };

    stateDir = lib.mkOption {
      type = lib.types.path;
      default = "/run/waveflow-acquisition";
      description = "Runtime state directory (sockets, pid files).";
    };

    listenPort = lib.mkOption {
      type = lib.types.port;
      default = 57391;
      description = "rqbit listen port (peer connections).";
    };

    serverUrl = lib.mkOption {
      type = lib.types.str;
      default = "http://127.0.0.1:4533";
      description = "WaveFlow server base URL the worker calls.";
    };

    workerTokenFile = lib.mkOption {
      type = lib.types.str;
      description = ''
        File holding the registered worker token (`wfw_…`) created by a
        WaveFlow administrator.
      '';
    };

    soulseekUrl = lib.mkOption {
      type = lib.types.str;
      default = "";
      description = "slskd base URL, or empty to disable Soulseek.";
    };

    fallbackQuality = lib.mkOption {
      type = lib.types.enum [ "source" "flac" "mp3-320" "opus-160" ];
      default = "opus-160";
      description = "Quality used only when a server job payload names none.";
    };

    tunnelListenPort = lib.mkOption {
      type = lib.types.port;
      default = 51821;
      description = "WireGuard listen port for wg-acq.";
    };

    wireguardAddress = lib.mkOption {
      type = lib.types.str;
      default = "100.64.0.2/32";
      description = "WireGuard interface address for wg-acq.";
    };

    wireguardPrivateKeyFile = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      description = ''
        File holding the WireGuard private key for wg-acq. Required.
        Read from sops via \`wireguardPrivateKeyFile.source\`.
      '';
    };

    wireguardPublicKey = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      description = ''
        WireGuard public key for wg-acq (the peer's public key, i.e. the VPN server).
        Required when \`wireguardPrivateKeyFile\` is set.
      '';
    };

    wireguardEndpoint = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      description = ''
        WireGuard endpoint (host:port) of the VPN server.
        Required when \`wireguardPrivateKeyFile\` is set.
      '';
    };

    wireguardAllowedIPs = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ "0.0.0.0/0" "::/0" ];
      description = "AllowedIPs for the wg-acq WireGuard tunnel.";
    };

    wireguardDNS = lib.mkOption {
      type = lib.types.nullOr lib.types.listOf lib.types.str;
      default = null;
      description = "DNS servers for the wg-acq tunnel.";
    };

    extraEnv = lib.mkOption {
      type = lib.types.attrsOf lib.types.str;
      default = { };
      description = "Additional environment variables passed to the sidecar.";
    };
  };

  config = lib.mkIf cfg.enable {
    # ----------------------------------------------------------------------
    # Users / groups
    # ----------------------------------------------------------------------
    users.users.${userName} = {
      isSystemUser = true;
      group = groupName;
      home = dataDir;
      description = "WaveFlow acquisition service user";
    };

    users.groups.${groupName} = {};

    # ----------------------------------------------------------------------
    # Directories
    # ----------------------------------------------------------------------
    systemd.tmpfiles.rules = [
      # Data directory (downloads, session state)
      "d ${dataDir} 0750 ${userName} ${groupName} -"
      # Runtime directory (sockets, pid files)
      "d ${stateDir} 0750 ${userName} ${groupName} -"
    ];

    # ----------------------------------------------------------------------
    # WireGuard tunnel: wg-acq
    # ----------------------------------------------------------------------
    networking.wireguard.interfaces.${wgInterface} = {
      address = [ wireguardAddress ];
      privateKeyFile = wireguardPrivateKeyFile;
      listenPort = tunnelListenPort;
      peers = lib.optionals (wireguardPrivateKeyFile != "") [
        {
          publicKey = wireguardPublicKey;
          endpoint = wireguardEndpoint;
          allowedIPs = wireguardAllowedIPs;
          persistentKeepalive = 25;
        }
      ];
      dns = wireguardDNS;
    };

    # ----------------------------------------------------------------------
    # rqbit torrent client, bound to wg-acq
    # ----------------------------------------------------------------------
    systemd.services.rqbit = {
      description = "rqbit torrent client over WireGuard";
      documentation = "https://github.com/rqbit/rqbit";
      wants = [ "network-online.target" "wireguard-${wgInterface}.target" ];
      after = [ "network-online.target" "wireguard-${wgInterface}.target" ];
      wantedBy = [ "multi-user.target" ];

      serviceConfig = {
        Type = "simple";
        User = userName;
        Group = groupName;
        WorkingDirectory = dataDir;
        StateDirectory = stateDir;
        StateDirectoryMode = "0750";
        RuntimeDirectory = stateDir;
        RuntimeDirectoryMode = "0750";
        ExecStartPre = "${pkgs.coreutils}/bin/mkdir -p ${dataDir}/downloads ${stateDir}/sessions";
        ExecStart = "${pkgs.rqbit}/bin/rqbit --data-dir ${dataDir}/downloads --listen ${toString listenPort} --bind-interface ${wgInterface} --webui-http-listen 127.0.0.1:0 --webui-ws-listen 127.0.0.1:0 --no-upnp --no-natpmp --no-dht --no-lsd --no-pex";
        Restart = "on-failure";
        RestartSec = 5;
        Environment = lib.mapAttrsToList (k: v: "${k}=${v}") {
          WAVEFLOW_ACQ_DATA_DIR = dataDir;
          WAVEFLOW_ACQ_STATE_DIR = stateDir;
          WAVEFLOW_ACQ_LISTEN_PORT = toString listenPort;
        } // cfg.extraEnv;
        DevicePolicy = "closed";
        PrivateDevices = false; # we need /dev/net/tun
        RestrictAddressFamilies = [ "AF_INET" "AF_INET6" "AF_UNIX" ];
      };
    };

    # ----------------------------------------------------------------------
    # WaveFlow acquisition worker: RFC-033 client over rqbit
    # ----------------------------------------------------------------------
    systemd.services.waveflow-acquisition = {
      description = "WaveFlow acquisition worker over rqbit";
      documentation = "https://github.com/Danguilhen/waveflow-acquisition";
      wants = [ "network-online.target" "rqbit.service" "wireguard-${wgInterface}.target" ];
      after = [ "network-online.target" "rqbit.service" "wireguard-${wgInterface}.target" ];
      wantedBy = [ "multi-user.target" ];

      serviceConfig = {
        Type = "simple";
        User = userName;
        Group = groupName;
        WorkingDirectory = dataDir;
        StateDirectory = stateDir;
        StateDirectoryMode = "0750";
        RuntimeDirectory = stateDir;
        RuntimeDirectoryMode = "0750";
        ExecStart = "${sidecar}/bin/waveflow-acquisition --server-url ${cfg.serverUrl} --worker-token-file ${cfg.workerTokenFile} --rqbit-url ${rqbitUrl} --data-dir ${dataDir} --quality ${cfg.fallbackQuality}"
          + lib.optionalString (cfg.soulseekUrl != "") " --soulseek-url ${cfg.soulseekUrl}";
        Restart = "on-failure";
        RestartSec = 5;
        Environment = lib.mapAttrsToList (k: v: "${k}=${v}") {
          WAVEFLOW_ACQ_RQBIT_URL = rqbitUrl;
          WAVEFLOW_ACQ_DATA_DIR = toString dataDir;
        } // cfg.extraEnv;
        DevicePolicy = "closed";
        PrivateDevices = false; # we need /dev/net/tun for outbound via wg-acq
        RestrictAddressFamilies = [ "AF_INET" "AF_INET6" "AF_UNIX" ];
      };
    };

    # ----------------------------------------------------------------------
    # Kill switch: the acquisition UID may only reach loopback and wg-acq.
    # All other traffic is dropped so nothing leaks outside the tunnel.
    # ----------------------------------------------------------------------
    networking.firewall.extraCommands = lib.mkIf cfg.enable ''
      uid=$(id -u ${userName} 2>/dev/null || true)
      if [ -n "$uid" ]; then
        iptables -N WF_ACQ_OUT 2>/dev/null || true
        iptables -F WF_ACQ_OUT
        iptables -A WF_ACQ_OUT -o lo -j ACCEPT
        iptables -A WF_ACQ_OUT -o ${wgInterface} -j ACCEPT
        iptables -A WF_ACQ_OUT -m limit --limit 6/min -j LOG --log-prefix "waveflow-acquisition-drop "
        iptables -A WF_ACQ_OUT -j DROP
        iptables -C OUTPUT -m owner --uid-owner "$uid" -j WF_ACQ_OUT 2>/dev/null \
          || iptables -I OUTPUT 1 -m owner --uid-owner "$uid" -j WF_ACQ_OUT
        if command -v ip6tables >/dev/null 2>&1; then
          ip6tables -N WF_ACQ_OUT6 2>/dev/null || true
          ip6tables -F WF_ACQ_OUT6
          ip6tables -A WF_ACQ_OUT6 -o lo -j ACCEPT
          ip6tables -A WF_ACQ_OUT6 -o ${wgInterface} -j ACCEPT
          ip6tables -A WF_ACQ_OUT6 -j DROP
          ip6tables -C OUTPUT -m owner --uid-owner "$uid" -j WF_ACQ_OUT6 2>/dev/null \
            || iptables -I OUTPUT 1 -m owner --uid-owner "$uid" -j WF_ACQ_OUT6
        fi
      fi
    '';

    networking.firewall.extraStopCommands = lib.mkIf cfg.enable ''
      uid=$(id -u ${userName} 2>/dev/null || true)
      if [ -n "$uid" ]; then
        iptables -D OUTPUT -m owner --uid-owner "$uid" -j WF_ACQ_OUT 2>/dev/null || true
        iptables -F WF_ACQ_OUT 2>/dev/null || true
        iptables -X WF_ACQ_OUT 2>/dev/null || true
        if command -v ip6tables >/dev/null 2>&1; then
          ip6tables -D OUTPUT -m owner --uid-owner "$uid" -j WF_ACQ_OUT6 2>/dev/null || true
          ip6tables -F WF_ACQ_OUT6 2>/dev/null || true
          ip6tables -X WF_ACQ_OUT6 2>/dev/null || true
        fi
      fi
    '';

    # Allow seeding peers to reach us over wg-acq.
    networking.firewall.interfaces.${wgInterface}.allowedUDPPorts = [ listenPort ];

    # ----------------------------------------------------------------------
    # sops secrets
    # ----------------------------------------------------------------------
    interlock.sops.secret."waveflow-acquisition/wireguard-private-key" = lib.mkIf (cfg.enable && wireguardPrivateKeyFile != "") {
      request = {
        owner = userName;
        group = groupName;
        mode = "0400";
        restartUnits = [ "wireguard-${wgInterface}.target" "rqbit.service" "waveflow-acquisition.service" ];
      };
      settings.key = "waveflow-acquisition/wireguard-private-key";
    };

  };
}
