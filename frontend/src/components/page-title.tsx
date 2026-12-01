/** The browser tab title for a destination. React moves it into the document head. */
export function PageTitle({ name }: { name: string }) {
  return <title>{`${name} · Knowledge Graph`}</title>;
}
