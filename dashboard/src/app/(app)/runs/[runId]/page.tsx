import type { Metadata } from "next";
import { notFound } from "next/navigation";

import { EstafetError, RunNotFoundError, UnavailableError } from "@estafet/sdk";

import { Run } from "@/components/run";
import { requireSession } from "@/lib/auth";
import { explain } from "@/lib/estafet";
import { loadRun } from "@/lib/queries";
import type { RunUpdate } from "@/lib/views";

export const metadata: Metadata = { title: "Run" };

export default async function RunPage({ params }: PageProps<"/runs/[runId]">) {
  const { runId } = await params;
  await requireSession(`/runs/${runId}`);
  let update: RunUpdate | null = null;
  let problem: string | null = null;
  try {
    update = await loadRun(runId, 0);
  } catch (error) {
    // Anything else that the server says about this id means that it is not an id.
    if (error instanceof RunNotFoundError || (error instanceof EstafetError && !(error instanceof UnavailableError))) notFound();
    problem = explain(error);
  }
  return <Run runId={runId} initial={update} problem={problem} />;
}
