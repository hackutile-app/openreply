import { prisma } from "@/lib/db/client";
import { getDMQueue, POSTBACK_JOB_NAME } from "@/lib/queue/client";
import { createInstagramContext, getConversations, getConversationMessages } from "@/lib/instagram/provider";

// Polling fallback for button taps. Meta does not deliver "messages" webhooks
// for this account, so a tap on the opening DM's button never reaches the
// webhook route. The tap does exist in the conversation as an inbound message
// whose text is the button label, so we read the inbox and queue the same
// postback job the webhook would have queued.
const EVERY_MS = Number(process.env.TAP_POLL_INTERVAL_MS ?? 30_000);
const LOOKBACK_MS = Number(process.env.TAP_POLL_LOOKBACK_MS ?? 30 * 60_000);
let running = false;

async function sweep() {
  const since = Date.now() - LOOKBACK_MS;
  const accounts = await prisma.instagramAccount.findMany({
    where: { provider: "META" },
    select: { id: true, instagramId: true, username: true, accessToken: true, provider: true, metaLogin: true, workspaceId: true, zernioAccountId: true },
  });
  for (const account of accounts) {
    const automations = await prisma.automation.findMany({
      where: { isActive: true, openingDmEnabled: true, instagramAccountId: account.id },
      select: { id: true, openingDmButtonLabel: true, followPromptButtonLabel: true },
    });
    if (!automations.length) continue;
    const context = await createInstagramContext(account);
    const conversations = await getConversations({ context, igUserId: account.instagramId });
    for (const conv of conversations) {
      const updated = conv.updated_time ? Date.parse(conv.updated_time) : 0;
      if (!updated || updated < since) continue;
      const last = conv.messages?.data?.[0];
      if (last && (last.from?.id === account.instagramId || last.from?.username === account.username)) continue;
      const user = conv.participants?.data?.find((p) => p.id !== account.instagramId && p.username !== account.username);
      if (!user) continue;
      const messages = await getConversationMessages({ context, conversationId: conv.id });
      for (let i = 0; i < messages.length - 1; i++) {
        const m = messages[i];
        const prev = messages[i + 1];
        const mine = (x: typeof m) => x.from?.id === account.instagramId || x.from?.username === account.username;
        if (mine(m) || !mine(prev)) continue;
        const at = m.created_time ? Date.parse(m.created_time) : 0;
        if (!at || at < since || !m.message) continue;
        const text = m.message.trim().toLowerCase();
        const matches = automations.filter((a) => (a.openingDmButtonLabel ?? "").trim().toLowerCase() === text || (a.followPromptButtonLabel ?? "").trim().toLowerCase() === text);
        if (!matches.length) continue;
        const handled = await prisma.webhookEvent.findFirst({ where: { object: "poll_tap", payload: { path: ["mid"], equals: m.id } }, select: { id: true } });
        if (handled) continue;
        const logs = await prisma.dmLog.findMany({
          where: { commenterId: user.id, instagramAccountId: account.id, status: "SENT", automationId: { in: matches.map((a) => a.id) } },
          orderBy: { dmSentAt: "desc" },
          take: 1,
          select: { automationId: true },
        });
        const auto = matches.find((a) => a.id === logs[0]?.automationId);
        if (!auto) continue;
        const isOpen = (auto.openingDmButtonLabel ?? "").trim().toLowerCase() === text;
        await prisma.webhookEvent.create({ data: { object: "poll_tap", payload: { mid: m.id, user: user.id }, workspaceId: account.workspaceId, status: "PROCESSED", processedAt: new Date() } });
        await getDMQueue().add(
          POSTBACK_JOB_NAME,
          {
            instagramAccountId: account.instagramId,
            accountConnectionId: account.id,
            userId: user.id,
            payload: isOpen ? `followcheck:${auto.id}:open` : `followcheck:${auto.id}`,
            mid: m.id,
          },
          { jobId: `postback_${account.instagramId}_${user.id}_${m.id.replace(/[^A-Za-z0-9_-]/g, "_")}` }
        );
        console.log("[Tap Poll] Queued tap", { automation: auto.id, user: user.id });
        break;
      }
    }
  }
}

async function tick() {
  if (running) return;
  running = true;
  try {
    await sweep();
  } catch (error) {
    console.error("[Tap Poll] failed:", error instanceof Error ? error.message : "unknown");
  } finally {
    running = false;
  }
}

setTimeout(() => void tick(), 15_000);
setInterval(() => void tick(), EVERY_MS);
