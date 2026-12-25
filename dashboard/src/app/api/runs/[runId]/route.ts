import { hasSession } from "@/lib/auth";
import { explain } from "@/lib/estafet";
import { loadRun } from "@/lib/queries";

export async function GET(request: Request, { params }: RouteContext<"/api/runs/[runId]">): Promise<Response> {
  if (!(await hasSession())) return Response.json({ error: "Please log in again" }, { status: 401 });
  const after = Number(new URL(request.url).searchParams.get("after") ?? 0);
  try {
    return Response.json(await loadRun((await params).runId, Number.isSafeInteger(after) ? after : 0));
  } catch (error) {
    return Response.json({ error: explain(error) }, { status: 502 });
  }
}
