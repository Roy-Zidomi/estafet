import type { Metadata } from "next";
import { redirect } from "next/navigation";

import { Logo } from "@/components/logo";
import { hasSession } from "@/lib/auth";

import { LoginForm } from "./form";

export const metadata: Metadata = { title: "Log in" };

export default async function LoginPage({ searchParams }: PageProps<"/login">) {
  if (await hasSession()) redirect("/");
  const { next } = await searchParams;
  return (
    <main className="login">
      <h1>
        <Logo />
        Estafet
      </h1>
      <LoginForm next={typeof next === "string" ? next : "/"} />
    </main>
  );
}
