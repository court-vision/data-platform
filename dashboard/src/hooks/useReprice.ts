import { useMutation } from "@tanstack/react-query"
import { toast } from "sonner"

import { apiFetch, type Schemas } from "@/lib/api"

/** Have the pricing engine read its tables again. It answers once it is asked, not once it has priced. */
export function useReprice() {
  return useMutation({
    mutationFn: () => apiFetch<Schemas["BaseResponse"]>("/v1/dashboard/engine/reprice", { method: "POST" }),
    onSuccess: () =>
      toast.success("Repricing", { description: "The engine reads its tables again. New prices are out in a few seconds." }),
    onError: (error) => toast.error("The engine was not asked", { description: error.message }),
  })
}
