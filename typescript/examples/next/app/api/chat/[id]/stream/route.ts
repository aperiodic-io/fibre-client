// GET /api/chat/[id]/stream: the AI SDK's resume route (useChat({ resume: true })), on Precog
// instead of Redis. 204 when the chat has no answer in flight; else that answer from its
// start, whichever process (or machine) is generating it. A reader whose producer died ends
// once nothing new comes for `idleMs` (30 s).
// Needs `ai`, `next` and `precog`; PRECOG_URL and PRECOG_KEY in the environment. `auth` and
// `readChat` are your app's: the session's user, and the chat as your database keeps it,
// with the id of its answer in flight (`activeStreamId`, a new id each generation, set by the
// POST that starts it and cleared when it ends).
import { UI_MESSAGE_STREAM_HEADERS } from 'ai';
import { after } from 'next/server';
import { createResumableStreamContext } from 'precog/resumable-stream';
import { auth, readChat } from '@/lib/chat';

const streams = createResumableStreamContext({ keyPrefix: 'acme/chat', waitUntil: after });

export async function GET(_: Request, { params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  // the chat, only if it is this user's: an answer is read by its stream id alone
  const user = await auth();
  const chat = user && (await readChat(id));
  if (!chat || chat.userId !== user.id) return new Response(null, { status: 404 });
  if (!chat.activeStreamId) return new Response(null, { status: 204 });
  const stream = await streams.resumeExistingStream(chat.activeStreamId);
  if (!stream) return new Response(null, { status: 204 });
  return new Response(stream.pipeThrough(new TextEncoderStream()), { headers: UI_MESSAGE_STREAM_HEADERS });
}
