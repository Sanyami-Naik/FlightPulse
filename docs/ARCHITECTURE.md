# Architecture notes

The canonical Mermaid architecture diagram is in the root README, which GitHub renders directly.

**Important behavior:** Publishing to the DLT does not automatically redeliver the webhook. The manual replay endpoint issues the webhook request after the receiver has recovered. Its offset commit records progress for the replay consumer group, not record deletion.
