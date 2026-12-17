# Changelog

## [0.1.24] - 2026-12-17

- Treat an audio-socket drop with no WebSocket close frame (hangup / Modal
  worker exit) as a normal close. Stop logging `akapulu avatar reader failed`
  and `akapulu avatar closed` as ERROR for that case. A close frame with an
  error code (for example 1011) still fails the reader.

## [0.1.23] - 2026-11-25

- Package README: drop the Pipecat version-tested / requires line (`pyproject.toml`
  already depends on `pipecat-ai[daily]>=1.12.0`).

## [0.1.22] - 2026-11-25

- Depend on `pipecat-ai[daily]` so a bare `pip install pipecat-akapulu` can import.
- Always use the Akapulu Labs production API origin (no `AKAPULU_API_URL` override).

## [0.1.21] - 2026-11-21

- README: document `akapulu_daily_params`, `attach(transport)`, and `wait_until_call_ready`.

## [0.1.20] - 2026-11-21

- Rename `note_avatar_video_frame` to `_note_avatar_video_frame` (attach-only).

## [0.1.19] - 2026-11-21

- `attach(transport)` captures Avatar video on the Daily client side path into
  the same `AkapuluAvatar` tap. No second pipeline processor. Await
  `wait_until_call_ready` before greeting.
- Rename Daily participant constants to `DAILY_AVATAR_USER_NAME` and
  `DAILY_BROWSER_USER_NAME`.

## [0.1.18] - 2026-11-21

- `AkapuluAvatar.attach(transport)` unsubscribes the voice bot from the Avatar
  microphone, starts Avatar video capture, and returns a processor for
  `transport.input()` so `call_is_ready` no longer needs bot-local wiring.
- `akapulu_daily_params()` returns DailyParams with audio/video out off and
  video in on. STT mute stays optional and outside this package.

## [0.1.17] - 2026-11-21

- When `call_is_ready` unlocks after decoded Avatar video frames, send
  `{"type":"call_ready"}` on the private audio socket so the worker can stamp
  Django `call_is_ready_at` (User Report cold start / status ready).

## [0.1.16] - 2026-11-20

- `call_is_ready` is owned by `AkapuluAvatar`: `note_avatar_video_frame()` after Daily
  `capture_participant_video`, then emit RTVI ready. Worker and Django poll ready are forced
  false until that gate. Assistant PCM stays locked until then.
- `BotStoppedSpeakingFrame` waits for the worker `{"type":"idle"}` ack after the last live
  speech PCM is published into Daily. TTS stop alone is not enough.
- `examples/foundational.py` starts Flux and Sonic in English. A later committed turn in another language switches both.
- `examples/foundational.py` turns off the Avatar microphone when that participant joins. The browser stays subscribed to it.

## [0.1.15] - 2026-11-09

- README matches the Pipecat service page. The worker publishes avatar video and audio. The voice bot has no Daily tile. The worker can take 5 to 10 seconds to start. Rendering starts after about 800 ms of assistant audio, and the render itself takes about 150 ms.

## [0.1.14] - 2026-11-09

- README / example comments drop the extra “all public avatars enabled” line. Hollis stays the example default.

## [0.1.13] - 2026-11-09

- `examples/foundational.py` defaults to Hollis and the male Cartesia Sonic voice.
- README matches that example default (PyPI description was still on Clara from 0.1.12).

## [0.1.12] - 2026-10-28

- The voice-bot meeting token is not an owner, and `permissions.hasPresence` is false. Daily Prebuilt shows the browser and the avatar. Daily ignores that permissions object on an owner token.

## [0.1.11] - 2026-10-28

- A status GET that hits the 15s read timeout is polled again until the 180s worker-url deadline. The open still needs one response that includes `worker_wss_url`. Any other lookup error still raises immediately.

## [0.1.10] - 2026-10-27

- `create_akapulu_call` reads `DAILY_API_KEY` and `AKAPULU_API_KEY`. It creates a private Daily room, mints the browser, voice-bot, and worker tokens, and posts the live session. `room_exp_secs` defaults to two hours. It returns the room URL, the bot token, the browser token, and `session_id`. The worker token is not returned.

## [0.1.9] - 2026-10-27

- Assistant audio is resampled to 24000 Hz before it is sent. A frame that is already 24000 Hz mono is sent unchanged. The pipeline rate no longer has to match the frames.

## [0.1.8] - 2026-10-26

- A debug trace stamps each audio-socket message when the bot hands it over. A message queued before the socket exists keeps that time. Opening the socket does not rewrite it.

## [0.1.7] - 2026-10-26

- `tail_secs` defaults to 0. A TTS stop sends `bot stopped` immediately. Pass `tail_secs` to keep a wait.
- `examples/foundational.py` uses Deepgram Flux (`flux-general-multi`), OpenAI `gpt-5.4-mini`, and Cartesia Sonic 3.6. The first committed turn locks that language on Flux and on Sonic.

## [0.1.6] - 2026-10-24

- Sample rate comes from `FrameProcessorSetup.audio_out_sample_rate` in `setup()`. `AkapuluAvatar` no longer takes `sample_rate`.
- `cleanup()` closes the worker sockets. A cancel during setup does not send `CancelFrame`.
- Pin is `pipecat-ai>=1.12.0`. Tested with Pipecat 1.14.0.
- README: say "The AkapuluAvatar Pipecat plugin" instead of "is a Pipecat plugin".
- README: call `AkapuluAvatar` a Pipecat plugin; drop the Django poll note from loading copy.
- README: spell out loading as RTVI server messages on the Daily call (StartFrame passes through; use status until call_is_ready).
- README: say Akapulu Labs worker, describe loading status for a loading UI, drop idle/tail_secs and AKAPULU_API_URL processor notes.
- `examples/foundational.py` hardcodes Clara and This is AI off. Drop `AKAPULU_AVATAR_ID` and `AKAPULU_SHOW_AI_LABEL`.

## [0.1.5] - 2026-10-23

- The post-speech tail treats a normal audio-socket close (code 1000 or 1001) as the call ending, and close cancels that tail. Pipecat no longer logs it as an unexpected exception.

## [0.1.4] - 2026-10-21

- A clean close of the audio socket stops the reader. `ConnectionClosedOK`, including close code 1001, is not logged as an error. An unexpected close still is.
- 0.1.3 was published from outside this git history and sent `bot_audio` messages the worker rejects. This release does not send those.

## [0.1.2] - 2026-10-19

- A loud chunk during the post-TTS wait starts that wait over. Leaving the wait unset held the gate open for the rest of the call.

## [0.1.1] - 2026-10-18

- Idle becomes speech on the first output chunk above the speaking threshold. `TTSStoppedFrame` still waits `tail_secs` and then flushes.
- `examples/foundational.py` creates the Daily room and the Akapulu session, then prints a join URL.

## [0.1.0] - 2026-10-14

- `AkapuluAvatar` sends assistant audio to the Akapulu worker and forwards loading status into the pipeline.
- Tested with Pipecat 1.12.0.
