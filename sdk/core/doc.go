// Stable operation identity on repeat. Core stores no packet and no reply state; what makes a repeat safe is that the id
// of the operation is stable. A caller derives the command id from its own operation and calls Client.SendCommand
// again with the same id after an Unknown or failed publish: a fresh grant is prepared and the stream deduplicates by
// Nats-Msg-Id inside its window. The id of a reply is derived from the id of its request (FINAL: once per request; PROGRESS: request,
// attempt and sequence), so a responder that answers a repeated command again from its own record publishes the same
// reply message and the stream stores it once.
//
// Core's readers never drop a message the NATS client has received: a received message waits in an in-process FIFO until Next returns it,
// and Core only sends InProgress for it (every AckWait/3) while it waits, so the broker does not redeliver it.
//
// An addressee that receives both commands and replies reads ONE durable consumer with Consumer.Inbox: a packet that is neither, or cannot be decoded, takes the command path, which refuses it.
package core
