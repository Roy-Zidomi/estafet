import Link from "next/link";

import { logout } from "@/app/login/actions";
import { Logo } from "@/components/logo";

export default function AppLayout({ children }: { children: React.ReactNode }) {
  return (
    <>
      <a className="skip" href="#content">
        Skip to the content
      </a>
      <header className="top">
        <Link href="/" className="brand">
          <Logo />
          Estafet
        </Link>
        <form action={logout}>
          <button type="submit" className="plain">
            Log out
          </button>
        </form>
      </header>
      <main id="content" tabIndex={-1}>
        {children}
      </main>
    </>
  );
}
