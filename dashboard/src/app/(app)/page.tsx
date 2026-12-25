import type { Metadata } from "next";

import { Runs } from "@/components/runs";
import { requireSession } from "@/lib/auth";
import { explain } from "@/lib/estafet";
import { findRuns } from "@/lib/queries";
import { parseFilter, type RunPage } from "@/lib/views";

export const metadata: Metadata = { title: "Runs" };

export default async function RunsPage({ searchParams }: PageProps<"/">) {
  await requireSession("/");
  const filter = parseFilter(await searchParams);
  let page: RunPage | null = null;
  let problem: string | null = null;
  try {
    page = await findRuns(filter);
  } catch (error) {
    problem = explain(error);
  }
  return (
    <>
      <h1>Runs</h1>
      <Runs filter={filter} initial={page} problem={problem} />
    </>
  );
}
