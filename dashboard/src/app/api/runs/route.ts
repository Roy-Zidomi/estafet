import { hasSession } from "@/lib/auth";
import { explain } from "@/lib/estafet";
import { findRuns } from "@/lib/queries";
import { parseFilter } from "@/lib/views";

export async function GET(request: Request): Promise<Response> {
  if (!(await hasSession())) return Response.json({ error: "Please log in again" }, { status: 401 });
  try {
    return Response.json(await findRuns(parseFilter(Object.fromEntries(new URL(request.url).searchParams))));
  } catch (error) {
    return Response.json({ error: explain(error) }, { status: 502 });
  }
}
