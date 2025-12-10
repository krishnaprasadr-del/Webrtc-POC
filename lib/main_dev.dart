// FULL WORKING FLUTTER WEBRTC + SSE CLIENT
// Using flutter_client_sse: ^2.0.3

import 'dart:async';
import 'dart:convert';
import 'dart:developer';
import 'package:flutter/material.dart';
import 'package:flutter_webrtc/flutter_webrtc.dart';
import 'package:flutter_client_sse/flutter_client_sse.dart';
import 'package:http/http.dart' as http;
import 'package:uuid/uuid.dart';
import 'package:flutter_client_sse/constants/sse_request_type_enum.dart';

const BACKEND_URL = "https://webrtcv3-ceg2fhh3hxdwb3fa.z03.azurefd.net";

void main() {
  runApp(const MaterialApp(home: VoiceAgent()));
}

class VoiceAgent extends StatefulWidget {
  const VoiceAgent({super.key});

  @override
  State<VoiceAgent> createState() => _VoiceAgentState();
}

class _VoiceAgentState extends State<VoiceAgent> {
  /// --- STATE ---
  String? sessionId;
  String locale = "en-IN";
  String voice = "en-IN-ArjunNeural";
  Map<String, List<dynamic>> voices = {};
  List<Map<String, dynamic>> transcript = [];

  RTCVideoRenderer remoteRenderer = RTCVideoRenderer();
  RTCPeerConnection? pc;
  MediaStream? localStream;
  String webrtcId = "";
  bool isConnected = false;
  bool isStarting = false;

  StreamSubscription? sseSub;
  Timer? heartbeat;

  @override
  void initState() {
    super.initState();
    remoteRenderer.initialize();
    boot();
  }

  @override
  void dispose() {
    sseSub?.cancel();
    heartbeat?.cancel();
    remoteRenderer.dispose();
    pc?.close();
    super.dispose();
  }

  /// ---------------------- BOOT --------------------------
  Future<void> boot() async {
    try {
      final resp = await http.post(Uri.parse("$BACKEND_URL/session/config"));
      if (resp.statusCode == 200) {
        final cfg = jsonDecode(resp.body);

        sessionId = cfg["session_id"];
        if (cfg["locale"] != null) locale = cfg["locale"];
        if (cfg["voice"] != null) voice = cfg["voice"];

        // Load voices
        final rv = await http.get(Uri.parse("$BACKEND_URL/voices"));
        voices = (jsonDecode(rv.body) as Map<String, dynamic>).map(
          (k, v) => MapEntry(k, List<dynamic>.from(v)),
        );

        // Connect SSE
        connectSSE("$BACKEND_URL/events/$sessionId");

        // Heartbeat every 10s
        heartbeat = Timer.periodic(const Duration(seconds: 10), (_) async {
          try {
            final r = await http.get(Uri.parse("$BACKEND_URL/"));
            if (r.statusCode == 200) {
              final h = jsonDecode(r.body);
              if (h["session_id"] != sessionId) {
                setState(() => sessionId = h["session_id"]);
              }
            }
          } catch (_) {}
        });

        setState(() {});
      }
    } catch (e) {
      print("BOOT ERROR: $e");
    }
  }

  /// ---------------------- SSE --------------------------
  void connectSSE(String url) {
    print("Connecting SSE → $url");

    sseSub?.cancel();
    sseSub =
        SSEClient.subscribeToSSE(
          url: url,
          method: SSERequestType.GET,
          header: {"Accept": "text/event-stream"},
        ).listen((event) {
          if (event.data == null || event.data!.isEmpty) return;

          try {
            final data = jsonDecode(event.data!);

            if (data["type"] == "stt") {
              addTranscript({
                "turn_id": data["turn_id"],
                "user_text": data["text"],
                "stt_ms": data["stt_ms"],
              });
            } else if (data["type"] == "speak") {
              addTranscript({
                "turn_id": data["turn_id"],
                "assistant_text": data["assistant_text"],
              });
            } else if (data["type"] == "turn") {
              addTranscript(data);
            } else if (data["type"] == "nudge") {
              addTranscript({
                "turn_id": data["turn_id"],
                "assistant_text": data["assistant_text"],
                "nudge": true,
              });
            }
          } catch (e) {
            print("SSE decode error: $e");
          }
        });
  }

  /// ---------------------- TRANSCRIPT --------------------------
  void addTranscript(Map<String, dynamic> patch) {
    setState(() {
      final turnId = patch["turn_id"].toString();
      final idx = transcript.indexWhere((e) => e["turn_id"] == turnId);

      if (idx == -1) {
        transcript.insert(0, {
          "turn_id": turnId,
          "when": TimeOfDay.now().format(context),
          ...patch,
        });
      } else {
        transcript[idx] = {
          ...transcript[idx],
          ...patch,
          "when": TimeOfDay.now().format(context),
        };
      }
    });
  }

  /// ---------------------- START CALL --------------------------
  Future<void> startCall() async {
    setState(() {
      isStarting = true;
    });

    webrtcId = const Uuid().v4();

    final config = {
      "iceServers": [
        {"urls": "stun:stun.l.google.com:19302"},
      ],
    };

    pc = await createPeerConnection(config);

    pc!.onTrack = (e) {
      remoteRenderer.srcObject = e.streams[0];
    };

    pc!.onIceCandidate = (candidate) async {
      if (candidate == null) return;
      await http.post(
        Uri.parse("$BACKEND_URL/webrtc/offer"),
        headers: {"Content-Type": "application/json"},
        body: jsonEncode({
          "type": "ice-candidate",
          "candidate": candidate.toMap(),
          "webrtc_id": webrtcId,
        }),
      );
    };

    localStream = await navigator.mediaDevices.getUserMedia({
      "audio": true,
      "video": false,
    });

    for (var track in localStream!.getTracks()) {
      pc!.addTrack(track, localStream!);
    }

    final offer = await pc!.createOffer({
      "offerToReceiveAudio": true,
      "offerToReceiveVideo": false,
    });
    await pc!.setLocalDescription(offer);

    final resp = await http.post(
      Uri.parse("$BACKEND_URL/webrtc/offer"),
      headers: {"Content-Type": "application/json"},
      body: jsonEncode({
        "sdp": offer.sdp,
        "type": offer.type,
        "webrtc_id": webrtcId,
      }),
    );
    log(resp.body);
    final answer = jsonDecode(resp.body);
    await pc!.setRemoteDescription(
      RTCSessionDescription(answer["sdp"], answer["type"]),
    );

    setState(() {
      isConnected = true;
      isStarting = false;
    });
  }

  /// ---------------------- STOP CALL --------------------------
  void stopCall() {
    pc?.close();
    pc = null;
    localStream?.dispose();
    remoteRenderer.srcObject = null;

    setState(() {
      isConnected = false;
      isStarting = false;
    });
  }

  /// ---------------------- UI --------------------------
  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(
        title: const Text("Xenie Voice Agent (Flutter)"),
        actions: [
          Text(
            "  $BACKEND_URL  ",
            style: const TextStyle(fontSize: 12, color: Colors.white54),
          ),
        ],
      ),
      body: Column(
        children: [
          // CONTROLS
          Padding(
            padding: const EdgeInsets.all(12),
            child: Row(
              children: [
                DropdownButton<String>(
                  value: locale,
                  items: voices.keys
                      .map(
                        (loc) => DropdownMenuItem(value: loc, child: Text(loc)),
                      )
                      .toList(),
                  onChanged: (v) {
                    if (v == null) return;
                    setState(() {
                      locale = v;
                      voice = voices[v]!.first["shortName"];
                    });
                  },
                ),
                const SizedBox(width: 12),
                DropdownButton<String>(
                  value: voice,
                  items: (voices[locale] ?? [])
                      .map<DropdownMenuItem<String>>(
                        (v) => DropdownMenuItem<String>(
                          value: v["shortName"] as String,
                          child: Text(v["shortName"] as String),
                        ),
                      )
                      .toList(),
                  onChanged: (v) {
                    if (v == null) return;
                    setState(() => voice = v);
                  },
                ),
                const Spacer(),
                ElevatedButton(
                  onPressed: isConnected || isStarting ? null : startCall,
                  child: isStarting
                      ? const SizedBox(
                          height: 16,
                          width: 16,
                          child: CircularProgressIndicator(strokeWidth: 2),
                        )
                      : const Text("Start"),
                ),
                const SizedBox(width: 12),
                OutlinedButton(
                  onPressed: isConnected ? stopCall : null,
                  child: const Text("Stop"),
                ),
              ],
            ),
          ),

          // AUDIO PANEL
          Container(
            height: 120,
            margin: const EdgeInsets.all(12),
            padding: const EdgeInsets.all(12),
            decoration: BoxDecoration(
              border: Border.all(color: Colors.white24),
              borderRadius: BorderRadius.circular(8),
            ),
            child: Center(
              child: Text(
                isConnected ? "Listening & Responding..." : "Idle",
                style: const TextStyle(fontSize: 16),
              ),
            ),
          ),

          // TRANSCRIPT
          const Divider(),
          const Text("Live Transcript", style: TextStyle(fontSize: 18)),
          Expanded(
            child: ListView.builder(
              itemCount: transcript.length,
              itemBuilder: (_, i) {
                final r = transcript[i];
                return ListTile(
                  title: Text("[${r['when']}] turn ${r['turn_id']}"),
                  subtitle: Column(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      if (r["user_text"] != null)
                        Text("You: ${r["user_text"]}"),
                      if (r["assistant_text"] != null)
                        Text("Bot: ${r["assistant_text"]}"),
                      const SizedBox(height: 4),
                      Wrap(
                        spacing: 8,
                        children: [
                          chip("STT", r["stt_ms"]),
                          chip("RAG", r["rag_ms"]),
                          chip("LLM", r["llm_ms"]),
                          chip("TTS", r["tts_ms"]),
                          chip("TOTAL", r["total_ms"]),
                        ],
                      ),
                    ],
                  ),
                );
              },
            ),
          ),
        ],
      ),
    );
  }

  Widget chip(String name, dynamic value) {
    return Chip(
      label: Text("$name ${value ?? 0} ms"),
      backgroundColor: Colors.blueGrey.shade700,
    );
  }
}
