import { NextResponse } from "next/server";

export const dynamic = "force-dynamic";

// Server-side proxy: the API key stays in the server environment and is
// never sent to the browser.
export async function GET() {
  const base = process.env.QUANTIVE_API_URL ?? "http://127.0.0.1:8000";
  const key = process.env.QUANTIVE_API_KEY;
  if (!key) {
    return NextResponse.json({ error: "not_configured" }, { status: 503 });
  }
  try {
    const res = await fetch(`${base}/overview`, {
      headers: { "X-API-Key": key },
      cache: "no-store",
      signal: AbortSignal.timeout(5000),
    });
    if (!res.ok) {
      return NextResponse.json({ error: "upstream_error", status: res.status }, { status: 502 });
    }
    return NextResponse.json(await res.json());
  } catch {
    return NextResponse.json({ error: "unreachable" }, { status: 502 });
  }
}
