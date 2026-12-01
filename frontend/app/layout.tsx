import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "QUANTIVE 2.0",
  description: "Market-data engine and strategy validation platform",
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
