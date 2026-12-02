# Spike: Reference video upload, attach, and submit wire on flow.google.com

- **Date:** 2026-12-02
- **Cost:** $0 (every submit POST was aborted fail-closed via `context.route` before leaving Chrome; `leaks=0`)
- **Scripts:** `scripts/dev/spike_reference_video_wire.py`, `scripts/dev/spike_reference_video_modes.py`, `scripts/dev/spike_reference_video_limits.py`

## Observed facts

1. **File upload accept list & protocol**
   - Toolbar `+` → `upload` opens a file input with `accept=".png,.jpg,.jpeg,.webp,.gif,.heif,.heic,.mp4,.m4v,.mov,.3gp,.avi"`.
   - First local video upload on an account renders `<flow-upload-consent-dialog>` with three action buttons in `mat-dialog-actions`: `[0]` Cancel, `[1]` Agree & don't show again, `[2]` Agree.
   - Local video upload uses Google Resumable Upload (not `maseQ`):
     - `POST /upload/v1/flow/upload/video/<project_id>` → HTTP 200, `x-goog-upload-status: active`.
     - `POST /upload/v1/flow/upload/video/<project_id>?upload_id=...&upload_protocol=resumable` → HTTP 200, `x-goog-upload-status: final`, JSON body containing `mediaId`, `workflow.name`, and `workflow.metadata.displayName` (filename stem without extension).
   - Server-side transcoding finishes asynchronously: the `@` picker initially renders the option without an `<img>` thumbnail, then renders an `<img>` with `/asb/<token>` once ready.

2. **Composer attachment & limits**
   - Selecting a video via `@` attaches a `button.chip-container` containing a `videocam` `<mat-icon>` in the prompt box's top media bar (not a text `.mention-chip`).
   - Mixing reference images and a reference video works: images appear as both `button.chip-container` (no `videocam`) and `.mention-chip`, while the video appears as a `button.chip-container` with `videocam`.
   - Attaching a second video produces a greyed chip with an `error` `<mat-icon>` and disables submission (max 1 reference video).
   - With a reference video attached, the settings pane hides the duration slider and fixes output duration to the reference video's length; aspect, resolution (`360p`/`720p`), count (`x1`–`x4`), and model remain selectable.

3. **Existing project videos (`Zzl0ze`)**
   - `Zzl0ze` returns workflow entries `[workflow_id, null, null, [displayName, [ts...], null, null, primaryMediaId, ...], projectId]` and generation records carrying poster `/asb/<token>`, allowing zero-reupload `@` selection by `media_id`.

4. **Submit wire (`jIps6`)**
   - Submitting with a reference video (solo or mixed with reference images) sends `batchexecute` RPC `jIps6` with model key `macaron_cookie_edit`, video `media_id` and frame range in the first input slot, and companion reference image `media_id`s in the trailing reference list.

## Live end-to-end verification (2026-12-02)

- Paid end-to-end verification via `gflow video r2v --ref-video <4.03s mp4> --model omni-1.2-flash --aspect 9:16 --max-credits 30`:
  - Resumable upload, automatic `<flow-upload-consent-dialog>` acceptance, transcode thumbnail readiness wait, `@` video chip binding, `jIps6` submit, `jwpduf`/`as29s` polling, and MP4 download all completed with exit 0 (`MEDIA_GENERATION_STATUS_SUCCESSFUL`, 1.70 MB, 4.03s MP4 matching input clip duration).
